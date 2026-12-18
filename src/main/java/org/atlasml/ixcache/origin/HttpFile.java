package org.atlasml.ixcache.origin;

import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_IOError;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.atlasml.ixcache.cache.Range;
import org.atlasml.ixcache.server.FileInfo;
import org.atlasml.ixcache.server.OpenFile;
import org.dcache.xrootd.core.XrootdException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A file open on an HTTP(S) origin. Ranges are read with one GET each (ranges
 * that follow each other are joined, up to {@link #MAX_GET} bytes), at most
 * {@link OriginConfig#maxConnsPerFile()} at a time, over keep-alive connections
 * to the location found at open. Connections idle for a while are closed, but
 * one is kept until the file is closed so that a dCache redirect stays valid.
 *
 * <p>A GET that fails is retried up to twice; if the location came from a
 * redirect, it is looked up again first (it may have expired).
 */
final class HttpFile implements OpenFile {

    private static final Logger log = LoggerFactory.getLogger(HttpFile.class);

    static final int MAX_GET = 8 * 1024 * 1024;
    private static final long IDLE_NANOS = TimeUnit.SECONDS.toNanos(60);

    private record Idle(HttpConnection conn, long since) {
    }

    private final HttpOrigin origin;
    private final URI url;
    private final FileInfo info;
    private final Semaphore slots;
    private final AtomicLong bytesRead = new AtomicLong();

    private URI target; // guarded by this
    private boolean redirected; // guarded by this
    private final Deque<Idle> idle = new ArrayDeque<>(); // most recently used first; guarded by this
    private boolean closed; // guarded by this

    HttpFile(HttpOrigin origin, URI url, HttpOrigin.Located at) {
        this.origin = origin;
        this.url = url;
        this.info = at.info();
        this.slots = new Semaphore(origin.config().maxConnsPerFile(), true);
        this.target = at.target();
        this.redirected = at.redirected();
        idle.push(new Idle(at.conn(), System.nanoTime()));
    }

    @Override
    public FileInfo info() {
        return info;
    }

    @Override
    public String describe() {
        return url.getScheme() + "://" + url.getAuthority() + url.getRawPath();
    }

    @Override
    public long bytesFromOrigin() {
        return bytesRead.get();
    }

    /** Ranges read with one GET: {@code [from, to)} of the request's ranges. */
    private record Piece(long offset, int length, int from, int to) {
    }

    static List<Piece> pieces(List<Range> ranges) {
        List<Piece> out = new ArrayList<>();
        int i = 0;
        while (i < ranges.size()) {
            Range first = ranges.get(i);
            long end = first.end();
            int j = i + 1;
            while (j < ranges.size() && ranges.get(j).offset() == end
                    && end + ranges.get(j).length() - first.offset() <= MAX_GET) {
                end += ranges.get(j).length();
                j++;
            }
            // A single range longer than MAX_GET stays one piece; fetch splits it.
            out.add(new Piece(first.offset(), (int) (end - first.offset()), i, j));
            i = j;
        }
        return out;
    }

    @Override
    public CompletableFuture<List<ByteBuffer>> readv(List<Range> ranges) {
        synchronized (this) {
            if (closed) {
                return CompletableFuture.failedFuture(new XrootdException(kXR_IOError, "file closed"));
            }
        }
        reapIdle();
        List<Piece> pieces = pieces(ranges);
        List<CompletableFuture<ByteBuffer>> parts = new ArrayList<>(pieces.size());
        for (Piece p : pieces) {
            if (p.length() == 0) {
                parts.add(CompletableFuture.completedFuture(ByteBuffer.allocate(0)));
            } else {
                parts.add(CompletableFuture.supplyAsync(() -> fetch(p.offset(), p.length()), origin.executor()));
            }
        }
        return CompletableFuture.allOf(parts.toArray(CompletableFuture[]::new)).handle((v, e) -> {
            if (e != null) {
                throw new CompletionException(unwrap(e));
            }
            List<ByteBuffer> out = new ArrayList<>(ranges.size());
            for (int k = 0; k < pieces.size(); k++) {
                Piece p = pieces.get(k);
                ByteBuffer whole = parts.get(k).join();
                int pos = 0;
                for (int r = p.from(); r < p.to(); r++) {
                    int n = ranges.get(r).length();
                    out.add(whole.slice(pos, n));
                    pos += n;
                }
            }
            ranges.forEach(r -> bytesRead.addAndGet(r.length()));
            return out;
        });
    }

    private static Throwable unwrap(Throwable e) {
        while (e instanceof CompletionException && e.getCause() != null) {
            e = e.getCause();
        }
        return HttpOrigin.forClient(e);
    }

    /** Reads {@code [offset, offset + length)}, in several GETs if it is long. */
    private ByteBuffer fetch(long offset, int length) {
        try {
            if (length <= MAX_GET) {
                return ByteBuffer.wrap(get(offset, length));
            }
            ByteBuffer out = ByteBuffer.allocate(length);
            for (int pos = 0; pos < length; pos += MAX_GET) {
                out.put(get(offset + pos, Math.min(MAX_GET, length - pos)));
            }
            return out.flip();
        } catch (IOException e) {
            throw new CompletionException(e);
        }
    }

    /** One ranged GET, with retries. */
    private byte[] get(long offset, int length) throws IOException {
        try {
            slots.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted", e);
        }
        try {
            for (int attempt = 1; ; attempt++) {
                URI t;
                boolean viaRedirect;
                synchronized (this) {
                    if (closed) {
                        throw new HttpOrigin.XrootdIOException(new XrootdException(kXR_IOError, "file closed"));
                    }
                    t = target;
                    viaRedirect = redirected;
                }
                HttpConnection c = null;
                try {
                    c = take(t);
                    HttpConnection conn = c;
                    HttpConnection.Response r = origin.withPermit(t,
                            () -> conn.get(t, offset, offset + length - 1, length));
                    if (r.status() == 206) {
                        long first = HttpOrigin.firstFromContentRange(r.header("content-range"));
                        if (first != offset || r.body().length != length) {
                            throw new IOException("origin " + describe() + " sent " + r.body().length
                                    + " bytes at " + first + " for " + length + " at " + offset);
                        }
                        giveBack(t, c);
                        c = null;
                        return r.body();
                    }
                    if (r.status() == 200) {
                        throw new HttpOrigin.XrootdIOException(new XrootdException(kXR_IOError,
                                "origin " + describe() + " ignores Range requests"));
                    }
                    throw HttpOrigin.statusError(t, r);
                } catch (HttpOrigin.HttpStatusException e) {
                    // A redirect target can expire; the original URL would give the same error again.
                    if (attempt >= 3 || !viaRedirect || e.status == 400 || e.status == 413 || e.status == 416) {
                        throw e;
                    }
                    log.debug("{}: {}, looking it up again", describe(), e.getMessage());
                    relocate(t);
                } catch (java.nio.file.NoSuchFileException e) {
                    // The door found the file, so a 404 from where it sent us means the redirect expired.
                    if (attempt >= 3 || !viaRedirect) {
                        throw e;
                    }
                    relocate(t);
                } catch (HttpOrigin.XrootdIOException e) {
                    throw e;
                } catch (IOException e) {
                    if (attempt >= 3) {
                        throw e;
                    }
                    log.debug("{}: {} (attempt {})", describe(), e.toString(), attempt);
                    if (attempt == 2 && viaRedirect) {
                        relocate(t);
                    }
                } finally {
                    if (c != null) {
                        c.close();
                    }
                }
            }
        } finally {
            slots.release();
        }
    }

    /** An idle connection to {@code t}, or a new one. */
    private HttpConnection take(URI t) throws IOException {
        synchronized (this) {
            while (!idle.isEmpty()) {
                Idle i = idle.pop();
                if (i.conn().reusable() && i.conn().serves(t)) {
                    return i.conn();
                }
                i.conn().close();
            }
        }
        return origin.connect(t);
    }

    private void giveBack(URI t, HttpConnection c) {
        synchronized (this) {
            if (!closed && c.reusable() && t.equals(target)) {
                idle.push(new Idle(c, System.nanoTime()));
                return;
            }
        }
        c.close();
    }

    /** Looks the file up again if {@code failed} is still the current location. */
    private void relocate(URI failed) throws IOException {
        synchronized (this) {
            if (!failed.equals(target) || closed) {
                return;
            }
            HttpOrigin.Located l = origin.locate(url);
            if (l.info().size() != info.size()) {
                l.conn().close();
                throw new HttpOrigin.XrootdIOException(new XrootdException(kXR_IOError,
                        "origin file " + describe() + " changed size: " + info.size() + " -> " + l.info().size()));
            }
            // Old connections go only now: closing them first could end the new redirect's transfer too.
            idle.forEach(i -> i.conn().close());
            idle.clear();
            target = l.target();
            redirected = l.redirected();
            idle.push(new Idle(l.conn(), System.nanoTime()));
        }
    }

    /** Closes connections idle too long, keeping the most recently used one. */
    private void reapIdle() {
        long now = System.nanoTime();
        synchronized (this) {
            while (idle.size() > 1 && now - idle.peekLast().since() > IDLE_NANOS) {
                idle.pollLast().conn().close();
            }
        }
    }

    @Override
    public void close() {
        synchronized (this) {
            closed = true;
            idle.forEach(i -> i.conn().close());
            idle.clear();
        }
    }

    @Override
    public String toString() {
        return describe();
    }
}
