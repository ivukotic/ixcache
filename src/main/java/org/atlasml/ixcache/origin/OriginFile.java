package org.atlasml.ixcache.origin;

import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_IOError;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import io.netty.buffer.ByteBuf;
import org.atlasml.ixcache.cache.Range;
import org.atlasml.ixcache.origin.OriginBackend.Handle;
import org.atlasml.ixcache.origin.OriginBackend.Target;
import org.atlasml.ixcache.origin.OriginConnection.ConnectionLostException;
import org.atlasml.ixcache.server.FileInfo;
import org.atlasml.ixcache.server.OpenFile;
import org.dcache.xrootd.core.XrootdException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A file open at an origin. One range becomes plain reads; several become
 * vector reads, split to respect the protocol's element-size and element-count
 * limits.
 *
 * <p>Origins serve the reads of one connection one after another, so a read of
 * many ranges is spread over several connections, each with its own open of the
 * file. The extra ones are opened at the first such read, without waiting for
 * them, and given back when unused for {@link #EXTRAS_IDLE_SECONDS}. They are
 * optional: what they fail to read is read over the file's main connection.
 *
 * <p>If the main connection is lost, the file is reopened once (from the
 * original URL, so a redirector can pick another server) and the read retried.
 */
final class OriginFile implements OpenFile {

    private static final Logger log = LoggerFactory.getLogger(OriginFile.class);

    /** Largest single kXR_read issued; longer ranges are read in parallel pieces. */
    static final int MAX_READ = 8 * 1024 * 1024;
    /** Largest total size of one kXR_readv. */
    static final int MAX_READV_BYTES = 16 * 1024 * 1024;
    private static final long EXTRAS_IDLE_SECONDS = 30;
    /** After an extra connection failed or none was free, how long not to ask for more. */
    private static final long EXTRAS_RETRY_NANOS = TimeUnit.SECONDS.toNanos(10);

    private final OriginBackend backend;
    private final Target target;
    private final FileInfo info;
    private final AtomicLong bytesRead = new AtomicLong();
    private Handle handle; // guarded by this
    private CompletableFuture<Handle> reopening; // guarded by this
    private boolean closed; // guarded by this

    private final List<CompletableFuture<Handle>> extras = new ArrayList<>(); // guarded by this
    private int parallelReads; // in progress; guarded by this
    private long lastParallelNanos; // guarded by this
    private long noExtrasUntilNanos = System.nanoTime(); // guarded by this
    private boolean idleCheckScheduled; // guarded by this

    OriginFile(OriginBackend backend, Target target, FileInfo info, Handle handle) {
        this.backend = backend;
        this.target = target;
        this.info = info;
        this.handle = handle;
    }

    @Override
    public FileInfo info() {
        return info;
    }

    @Override
    public CompletableFuture<List<ByteBuffer>> readv(List<Range> ranges) {
        Handle h;
        synchronized (this) {
            h = handle;
        }
        CompletableFuture<Handle> current = h.conn().isActive()
                ? CompletableFuture.completedFuture(h) : reopen(h);
        return current.thenCompose(x -> read(x, ranges)).exceptionallyCompose(e -> {
            if (OriginConnection.unwrap(e) instanceof ConnectionLostException) {
                return reopen(h).thenCompose(x -> read(x, ranges));
            }
            return CompletableFuture.failedFuture(OriginConnection.unwrap(e));
        }).thenApply(data -> {
            ranges.forEach(r -> bytesRead.addAndGet(r.length()));
            return data;
        });
    }

    @Override
    public long bytesFromOrigin() {
        return bytesRead.get();
    }

    /** Replaces {@code failed} with a fresh open, once, however many reads notice it. */
    private synchronized CompletableFuture<Handle> reopen(Handle failed) {
        if (closed) {
            return CompletableFuture.failedFuture(new XrootdException(kXR_IOError, "file closed"));
        }
        if (handle != failed) {
            return CompletableFuture.completedFuture(handle);
        }
        if (reopening == null) {
            reopening = backend.open(target, false).thenApply(opened -> {
                synchronized (this) {
                    reopening = null;
                    if (closed) {
                        opened.handle().release();
                        throw new IllegalStateException("file closed during reopen");
                    }
                    if (opened.info().size() != info.size()) {
                        opened.handle().release();
                        throw new IllegalStateException("origin file changed size on reopen: "
                                + info.size() + " -> " + opened.info().size());
                    }
                    handle.release();
                    handle = opened.handle();
                    return handle;
                }
            });
            reopening.whenComplete((v, e) -> {
                if (e != null) {
                    synchronized (this) {
                        reopening = null;
                    }
                }
            });
        }
        return reopening;
    }

    /**
     * The extra opens of this file, up to {@code wanted}, of which some may still
     * be in progress. The caller must call {@link #parallelReadDone} afterwards.
     */
    private synchronized List<CompletableFuture<Handle>> startParallelRead(int wanted) {
        parallelReads++;
        extras.removeIf(f -> {
            if (f.isDone() && !f.isCompletedExceptionally() && !f.join().conn().isActive()) {
                f.join().release();
                return true;
            }
            return false;
        });
        int more = Math.min(wanted, backend.config().maxConnsPerFile() - 1) - extras.size();
        for (int i = 0; i < more && !closed && System.nanoTime() - noExtrasUntilNanos >= 0; i++) {
            CompletableFuture<Handle> f = backend.open(target, true).thenApply(o -> {
                if (o.info().size() != info.size()) {
                    o.handle().release();
                    throw ioError("origin file has another size on " + o.handle().conn());
                }
                return o.handle();
            });
            extras.add(f);
            f.whenComplete((h, e) -> extraOpened(f, h, e));
        }
        if (!extras.isEmpty() && !idleCheckScheduled) {
            idleCheckScheduled = true;
            backend.schedule(this::releaseIdleExtras, EXTRAS_IDLE_SECONDS);
        }
        return List.copyOf(extras);
    }

    private synchronized void extraOpened(CompletableFuture<Handle> f, Handle h, Throwable e) {
        if (e != null) {
            log.debug("no extra connection for {}: {}", target, OriginConnection.unwrap(e).toString());
            extras.remove(f);
            noExtrasUntilNanos = System.nanoTime() + EXTRAS_RETRY_NANOS;
        } else if (!extras.contains(f)) { // given up meanwhile
            h.release();
        }
    }

    /** Stops using an extra open that failed to read. */
    private synchronized void dropExtra(Handle h, Throwable e) {
        log.debug("read over an extra connection for {} failed: {}", target, OriginConnection.unwrap(e).toString());
        extras.removeIf(f -> f.isDone() && !f.isCompletedExceptionally() && f.join() == h);
        noExtrasUntilNanos = System.nanoTime() + EXTRAS_RETRY_NANOS;
        h.release();
    }

    private synchronized void parallelReadDone() {
        parallelReads--;
        lastParallelNanos = System.nanoTime();
    }

    private synchronized void releaseIdleExtras() {
        idleCheckScheduled = false;
        if (closed || extras.isEmpty()) {
            return;
        }
        if (parallelReads > 0
                || System.nanoTime() - lastParallelNanos < TimeUnit.SECONDS.toNanos(EXTRAS_IDLE_SECONDS)) {
            idleCheckScheduled = true;
            backend.schedule(this::releaseIdleExtras, EXTRAS_IDLE_SECONDS);
            return;
        }
        releaseExtras();
    }

    /** Gives back all extra opens; those in progress are released when done. */
    private synchronized void releaseExtras() {
        List<CompletableFuture<Handle>> old = List.copyOf(extras);
        extras.clear();
        old.forEach(f -> f.thenAccept(Handle::release));
    }

    private CompletableFuture<List<ByteBuffer>> read(Handle h, List<Range> ranges) {
        List<ByteBuffer> out = new ArrayList<>(ranges.size());
        for (Range r : ranges) {
            out.add(ByteBuffer.allocate(r.length()));
        }
        List<CompletableFuture<Void>> ops = new ArrayList<>();
        if (ranges.size() == 1) {
            Range r = ranges.get(0);
            for (int pos = 0; pos < r.length(); pos += MAX_READ) {
                int at = pos;
                int len = Math.min(MAX_READ, r.length() - pos);
                ops.add(h.conn().send(Requests.read(h.fh(), r.offset() + at, len)).thenAccept(reply -> {
                    try {
                        if (reply.data().readableBytes() != len) {
                            throw ioError("short read from origin " + h.conn() + ": "
                                    + reply.data().readableBytes() + " of " + len + " bytes at " + (r.offset() + at));
                        }
                        copy(reply.data(), reply.data().readerIndex(), out.get(0), at, len);
                    } finally {
                        reply.data().release();
                    }
                }));
            }
        } else {
            List<Piece> pieces = pieces(ranges);
            OriginConfig cfg = backend.config();
            if (cfg.maxConnsPerFile() > 1 && pieces.size() >= cfg.parallelRanges()) {
                ParallelRead p = new ParallelRead(h, pieces, out);
                p.start(startParallelRead(pieces.size() - 1));
                return p.result.whenComplete((v, e) -> parallelReadDone()).thenApply(v -> out);
            }
            for (int from = 0; from < pieces.size();) {
                List<Piece> batch = pieces.subList(from, batchEnd(pieces, from, pieces.size()));
                ops.add(readv(h, batch, out));
                from += batch.size();
            }
        }
        return CompletableFuture.allOf(ops.toArray(CompletableFuture[]::new)).thenApply(v -> out);
    }

    /** Reads {@code batch} with one vector read, into the buffers. */
    private static CompletableFuture<Void> readv(Handle h, List<Piece> batch, List<ByteBuffer> out) {
        return h.conn().send(Requests.readv(h.fh(), batch.stream().map(Piece::wire).toList())).thenAccept(reply -> {
            try {
                scatter(h, reply.data(), batch, out);
            } finally {
                reply.data().release();
            }
        });
    }

    /**
     * One read spread over the main open and the extra ones. Each takes a share
     * of what is left whenever it finishes one, so a slow or late connection just
     * reads less. Shares shrink towards the end; every connection has two in
     * flight, so that it does not sit idle for a round trip between them.
     */
    private final class ParallelRead {

        final CompletableFuture<Void> result = new CompletableFuture<>();
        private final Handle main;
        private final List<Piece> pieces;
        private final List<ByteBuffer> out;

        // Guarded by this.
        private int next;
        private final Deque<List<Piece>> failed = new ArrayDeque<>(); // to read again
        private final Set<Handle> dropped = Collections.newSetFromMap(new IdentityHashMap<>());
        private int unread;
        private int workers;

        ParallelRead(Handle main, List<Piece> pieces, List<ByteBuffer> out) {
            this.main = main;
            this.pieces = pieces;
            this.out = out;
            this.unread = pieces.size();
        }

        void start(List<CompletableFuture<Handle>> extra) {
            synchronized (this) {
                workers = 1 + extra.size();
            }
            work(main);
            for (CompletableFuture<Handle> f : extra) {
                f.whenComplete((h, e) -> {
                    if (e == null) {
                        work(h);
                    } else {
                        synchronized (this) {
                            workers--;
                        }
                    }
                });
            }
        }

        private void work(Handle h) {
            readNext(h);
            readNext(h);
        }

        private synchronized List<Piece> take(Handle h) {
            if (result.isDone() || dropped.contains(h)) {
                return null;
            }
            if (!failed.isEmpty()) {
                return failed.poll();
            }
            int left = pieces.size() - next;
            if (left == 0) {
                return null;
            }
            int share = workers == 1 ? left : Math.ceilDiv(left, 2 * workers);
            List<Piece> batch = pieces.subList(next, batchEnd(pieces, next, next + share));
            next += batch.size();
            return batch;
        }

        private void readNext(Handle h) {
            List<Piece> batch = take(h);
            if (batch == null) {
                return;
            }
            readv(h, batch, out).whenComplete((v, e) -> {
                if (e == null) {
                    boolean done;
                    synchronized (this) {
                        unread -= batch.size();
                        done = unread == 0;
                    }
                    if (done) {
                        result.complete(null);
                    } else {
                        readNext(h);
                    }
                } else if (h == main) {
                    result.completeExceptionally(e);
                } else {
                    boolean first;
                    synchronized (this) {
                        failed.add(batch);
                        first = dropped.add(h);
                        if (first) {
                            workers--;
                        }
                    }
                    if (first) {
                        dropExtra(h, e);
                    }
                    readNext(main); // it may have run out of work already
                }
            });
        }
    }

    /** A readv element: part of request range {@code index}, landing at {@code pos} in its buffer. */
    private record Piece(int index, int pos, Range wire) {
    }

    /** Splits ranges into readv elements of at most the protocol's size. */
    private static List<Piece> pieces(List<Range> ranges) {
        List<Piece> out = new ArrayList<>();
        for (int i = 0; i < ranges.size(); i++) {
            Range r = ranges.get(i);
            for (int pos = 0; pos < r.length(); pos += Requests.READV_IOR_MAX) {
                out.add(new Piece(i, pos, new Range(r.offset() + pos,
                        Math.min(Requests.READV_IOR_MAX, r.length() - pos))));
            }
        }
        return out;
    }

    /** Where a request starting at {@code from} must end, to be within protocol limits and {@code to}. */
    private static int batchEnd(List<Piece> pieces, int from, int to) {
        int end = from;
        long bytes = 0;
        while (end < to && end - from < Requests.READV_IOV_MAX
                && (end == from || bytes + pieces.get(end).wire().length() <= MAX_READV_BYTES)) {
            bytes += pieces.get(end++).wire().length();
        }
        return end;
    }

    /** Copies a readv reply (16-byte header per element, then its data) into the buffers. */
    private static void scatter(Handle h, ByteBuf data, List<Piece> batch, List<ByteBuffer> out) {
        int idx = data.readerIndex();
        for (Piece p : batch) {
            if (data.writerIndex() - idx < 16) {
                throw ioError("truncated readv reply from origin " + h.conn());
            }
            int rlen = data.getInt(idx + 4);
            long offset = data.getLong(idx + 8);
            if (offset != p.wire().offset() || rlen != p.wire().length()
                    || data.writerIndex() - idx - 16 < rlen) {
                throw ioError("readv reply from origin " + h.conn() + " does not match request: got "
                        + rlen + "@" + offset + ", wanted " + p.wire().length() + "@" + p.wire().offset());
            }
            copy(data, idx + 16, out.get(p.index()), p.pos(), rlen);
            idx += 16 + rlen;
        }
    }

    /** An I/O error raised inside a completion stage (reaches the client as kXR_IOError). */
    private static CompletionException ioError(String message) {
        return new CompletionException(new IOException(message));
    }

    private static void copy(ByteBuf src, int srcIndex, ByteBuffer dst, int dstPos, int len) {
        ByteBuffer target = dst.duplicate();
        target.limit(dstPos + len).position(dstPos);
        src.getBytes(srcIndex, target);
    }

    @Override
    public void close() {
        Handle h;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            h = handle;
            releaseExtras();
        }
        h.release();
    }
}
