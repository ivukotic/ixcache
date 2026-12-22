package org.atlasml.ixcache.server;

import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_ArgInvalid;
import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_ArgMissing;
import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_ArgTooLong;
import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_FSError;
import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_FileNotOpen;
import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_IOError;
import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_NotAuthorized;
import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_NotFound;
import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_Qconfig;
import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_ServerError;
import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_readable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.channels.ClosedChannelException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.ReferenceCountUtil;
import org.atlasml.ixcache.cache.Range;
import org.atlasml.ixcache.path.RequestPath;
import org.atlasml.ixcache.telemetry.Telemetry;
import org.atlasml.ixcache.telemetry.TransferRecord;
import org.dcache.xrootd.core.XrootdException;
import org.dcache.xrootd.core.XrootdProtocolRequestHandler;
import org.dcache.xrootd.protocol.messages.CloseRequest;
import org.dcache.xrootd.protocol.messages.GenericReadRequestMessage.EmbeddedReadRequest;
import org.dcache.xrootd.protocol.messages.OkResponse;
import org.dcache.xrootd.protocol.messages.OpenRequest;
import org.dcache.xrootd.protocol.messages.OpenResponse;
import org.dcache.xrootd.protocol.messages.PingRequest;
import org.dcache.xrootd.protocol.messages.QueryRequest;
import org.dcache.xrootd.protocol.messages.QueryResponse;
import org.dcache.xrootd.protocol.messages.ReadRequest;
import org.dcache.xrootd.protocol.messages.ReadResponse;
import org.dcache.xrootd.protocol.messages.ReadVRequest;
import org.dcache.xrootd.protocol.messages.ReadVResponse;
import org.dcache.xrootd.protocol.messages.StatRequest;
import org.dcache.xrootd.protocol.messages.StatResponse;
import org.dcache.xrootd.protocol.messages.XrootdRequest;
import org.dcache.xrootd.util.FileStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles file requests on one authenticated client connection.
 *
 * <p>Requests that need the backend return {@code null} to xrootd4j and answer
 * later from the backend's completion, so many requests can be outstanding on a
 * connection at once; replies are matched to requests by stream ID. All state is
 * touched only on the channel's event loop.
 */
final class ClientHandler extends XrootdProtocolRequestHandler {

    private static final Logger log = LoggerFactory.getLogger(ClientHandler.class);

    /** Largest single read or vector read reply. Clients read in chunks well below this. */
    static final int MAX_READ_BYTES = 256 * 1024 * 1024;
    /** Vector read limits advertised through kXR_Qconfig, as in the reference server. */
    static final int READV_IOV_MAX = 1024;
    static final int READV_IOR_MAX = 2097136;
    /**
     * Read bytes a connection may have requested and not yet been sent; past
     * this, or while its outbound buffer is above the high water mark, no more
     * requests are read from it, so a slow or greedy client cannot fill memory.
     */
    static final long MAX_PENDING_BYTES = 64L * 1024 * 1024;

    private final Backend backend;
    private final Optional<String> site;
    private final Telemetry telemetry; // may be null
    private final ReadBudget budget; // shared by all connections of the server
    private final Map<Integer, Open> files = new HashMap<>();
    /** Grants of reads still waiting for the budget. */
    private final Set<CompletableFuture<Void>> waiting = new HashSet<>();
    private int nextHandle;
    private long pendingBytes;
    private ChannelHandlerContext ctx;

    /** A file this client has open, with what it did, for telemetry. */
    private static final class Open {
        final OpenFile file;
        final String path;
        final long openedNanos = System.nanoTime();
        long readOps;
        long readvOps;
        long readvElements;
        long bytesOut;
        long errors;

        Open(OpenFile file, String path) {
            this.file = file;
            this.path = path;
        }
    }

    ClientHandler(Backend backend, Optional<String> site, Telemetry telemetry, ReadBudget budget) {
        this.backend = backend;
        this.site = site;
        this.telemetry = telemetry;
        this.budget = budget;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        this.ctx = ctx;
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        // Reads that have not started never will: their replies could not be sent.
        for (CompletableFuture<Void> grant : List.copyOf(waiting)) {
            if (budget.cancel(grant)) {
                grant.completeExceptionally(new ClosedChannelException());
            }
        }
        waiting.clear();
        for (Open o : files.values()) {
            o.file.close();
            report(o, "disconnected");
        }
        files.clear();
        super.channelInactive(ctx);
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
        updateAutoRead();
        super.channelWritabilityChanged(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (cause instanceof IOException) {
            log.debug("{} connection error: {}", ctx.channel().remoteAddress(), cause.toString());
        } else {
            log.warn("{} closing after unexpected error", ctx.channel().remoteAddress(), cause);
        }
        ctx.close();
    }

    @Override
    protected Object doOnOpen(ChannelHandlerContext ctx, OpenRequest msg) throws XrootdException {
        if (msg.isNew() || msg.isDelete() || msg.isReadWrite() || msg.isAppend()) {
            throw new XrootdException(kXR_NotAuthorized, "ixcache is read-only");
        }
        backend.open(msg.getPath(), msg.getOpaque()).whenComplete((file, err) -> onLoop(() -> {
            if (err != null) {
                fail(msg, err);
            } else if (!ctx.channel().isActive()) {
                file.close();
            } else {
                int fh = nextHandle++;
                files.put(fh, new Open(file, msg.getPath()));
                FileStatus fs = msg.isRetStat() ? status(file.info()) : null;
                respond(ctx, new OpenResponse(msg, fh, null, null, fs));
            }
        }));
        return null;
    }

    @Override
    protected Object doOnStat(ChannelHandlerContext ctx, StatRequest msg) throws XrootdException {
        if (msg.getTarget() == StatRequest.Target.FHANDLE) {
            return new StatResponse(msg, status(open(msg.getFhandle()).file.info()));
        }
        reply(msg, backend.stat(msg.getPath(), msg.getOpaque()),
                info -> new StatResponse(msg, status(info)));
        return null;
    }

    @Override
    protected Object doOnRead(ChannelHandlerContext ctx, ReadRequest msg) throws XrootdException {
        Open o = open(msg.getFileHandle());
        if (msg.getReadOffset() < 0 || msg.bytesToRead() < 0) {
            throw new XrootdException(kXR_ArgInvalid, "negative offset or length");
        }
        if (msg.bytesToRead() > MAX_READ_BYTES) {
            throw new XrootdException(kXR_ArgTooLong, "read larger than " + MAX_READ_BYTES);
        }
        Range r = new Range(msg.getReadOffset(), msg.bytesToRead()).clamp(o.file.info().size());
        o.readOps++;
        if (r.length() == 0) {
            return new ReadResponse(msg, Unpooled.EMPTY_BUFFER, false);
        }
        read(msg, r.length(), () -> o.file.read(List.of(r)),
                data -> new ReadResponse(msg, data.get(0), false),
                err -> {
                    if (err == null) {
                        o.bytesOut += r.length();
                    } else {
                        o.errors++;
                    }
                });
        return null;
    }

    @Override
    protected Object doOnReadV(ChannelHandlerContext ctx, ReadVRequest msg) throws XrootdException {
        EmbeddedReadRequest[] reqs = msg.getReadRequestList();
        if (reqs.length == 0) {
            throw new XrootdException(kXR_ArgMissing, "empty vector read");
        }
        if (reqs.length > READV_IOV_MAX) {
            throw new XrootdException(kXR_ArgTooLong, "more than " + READV_IOV_MAX + " elements");
        }

        // Elements may name different files: one backend read per file.
        Map<Open, List<Integer>> byFile = new LinkedHashMap<>();
        Range[] ranges = new Range[reqs.length];
        long total = 0;
        for (int i = 0; i < reqs.length; i++) {
            EmbeddedReadRequest e = reqs[i];
            if (e.getOffset() < 0 || e.BytesToRead() < 0) {
                throw new XrootdException(kXR_ArgInvalid, "negative offset or length");
            }
            Open o = open(e.getFileHandle());
            ranges[i] = new Range(e.getOffset(), e.BytesToRead());
            // Clients require every element in full; the reference server fails the
            // whole request when one extends past EOF, and so do we.
            if (ranges[i].end() > o.file.info().size()) {
                throw new XrootdException(kXR_FSError, "vector read past end of file");
            }
            total += ranges[i].length();
            byFile.computeIfAbsent(o, f -> new ArrayList<>()).add(i);
        }
        if (total > MAX_READ_BYTES) {
            throw new XrootdException(kXR_ArgTooLong, "vector read larger than " + MAX_READ_BYTES);
        }

        byFile.forEach((o, idx) -> {
            o.readvOps++;
            o.readvElements += idx.size();
        });
        read(msg, total, () -> readParts(byFile, ranges, reqs.length),
                data -> new ReadVResponse(msg, reqs, data, 0, reqs.length, false),
                err -> {
                    byFile.forEach((o, idx) -> {
                        if (err == null) {
                            idx.forEach(i -> o.bytesOut += ranges[i].length());
                        } else {
                            o.errors++;
                        }
                    });
                });
        return null;
    }

    /** Reads the elements of a vector read, one backend read per file. */
    private static CompletableFuture<ByteBuf[]> readParts(Map<Open, List<Integer>> byFile, Range[] ranges,
            int count) {
        List<CompletableFuture<List<ByteBuf>>> parts = new ArrayList<>(byFile.size());
        byFile.forEach((o, idx) -> parts.add(o.file.read(idx.stream().map(i -> ranges[i]).toList())));
        // allOf completes once every part has, so a failure can release the parts that succeeded.
        return CompletableFuture.allOf(parts.toArray(CompletableFuture[]::new))
                .handle((v, err) -> {
                    if (err != null) {
                        parts.stream().filter(p -> !p.isCompletedExceptionally())
                                .forEach(p -> p.join().forEach(ByteBuf::release));
                        throw err instanceof CompletionException c ? c : new CompletionException(err);
                    }
                    ByteBuf[] data = new ByteBuf[count];
                    int part = 0;
                    for (List<Integer> idx : byFile.values()) {
                        List<ByteBuf> bufs = parts.get(part++).join();
                        for (int k = 0; k < idx.size(); k++) {
                            data[idx.get(k)] = bufs.get(k);
                        }
                    }
                    return data;
                });
    }

    @Override
    protected Object doOnClose(ChannelHandlerContext ctx, CloseRequest msg) throws XrootdException {
        Open o = files.remove(msg.getFileHandle());
        if (o == null) {
            throw new XrootdException(kXR_FileNotOpen, "invalid file handle");
        }
        o.file.close();
        report(o, "closed");
        return withOk(msg);
    }

    @Override
    protected Object doOnQuery(ChannelHandlerContext ctx, QueryRequest msg) throws XrootdException {
        if (msg.getReqcode() != kXR_Qconfig) {
            return unsupported(ctx, msg);
        }
        // One line per requested name; unknown names are echoed back, as xrootd does.
        StringBuilder sb = new StringBuilder();
        for (String name : msg.getArgs().trim().split("\\s+")) {
            sb.append(switch (name) {
                case "readv_iov_max" -> String.valueOf(READV_IOV_MAX);
                case "readv_ior_max" -> String.valueOf(READV_IOR_MAX);
                case "sitename" -> site.orElse(name);
                default -> name;
            }).append('\n');
        }
        return new QueryResponse(msg, sb.toString());
    }

    @Override
    protected Object doOnPing(ChannelHandlerContext ctx, PingRequest msg) {
        return new OkResponse<>(msg);
    }

    private Open open(int fh) throws XrootdException {
        Open o = files.get(fh);
        if (o == null) {
            throw new XrootdException(kXR_FileNotOpen, "invalid file handle");
        }
        return o;
    }

    /** Answers {@code msg} on the event loop when {@code f} completes. */
    private <T, R extends XrootdRequest> void reply(R msg, CompletableFuture<T> f,
            Function<T, Object> response) {
        reply(msg, f, () -> { }, response, err -> { });
    }

    /**
     * As above; {@code done} then runs on the event loop with the error, or null on
     * success. A response not sent because the client has gone is released.
     * {@code release} runs once the response is written to the socket, or not sent.
     */
    private <T, R extends XrootdRequest> void reply(R msg, CompletableFuture<T> f, Runnable release,
            Function<T, Object> response, Consumer<Throwable> done) {
        f.whenComplete((v, err) -> onLoop(() -> {
            done.accept(err);
            if (err != null) {
                release.run();
                fail(msg, err);
                return;
            }
            Object r = response.apply(v);
            if (ctx.channel().isActive()) {
                respond(ctx, r).addListener(w -> release.run());
            } else {
                ReferenceCountUtil.release(r);
                release.run();
            }
        }));
    }

    /**
     * Answers {@code msg} with what {@code read} returns, starting it once the
     * server-wide budget has room for {@code bytes}. The bytes count against this
     * connection from now, and against the budget from the start of the read, until
     * the reply is written.
     */
    private <T, R extends XrootdRequest> void read(R msg, long bytes, Supplier<CompletableFuture<T>> read,
            Function<T, Object> response, Consumer<Throwable> done) {
        reserve(bytes);
        CompletableFuture<Void> grant = budget.acquire(bytes);
        CompletableFuture<T> f;
        if (grant.isDone()) {
            f = start(read);
        } else {
            waiting.add(grant);
            f = grant.thenComposeAsync(v -> {
                waiting.remove(grant);
                return ctx.channel().isActive() ? start(read)
                        : CompletableFuture.failedFuture(new ClosedChannelException());
            }, ctx.executor());
        }
        reply(msg, f, () -> {
            unreserve(bytes);
            // Not granted when the client went away while the read waited.
            if (grant.isDone() && !grant.isCompletedExceptionally()) {
                budget.release(bytes);
            }
        }, response, done);
    }

    private static <T> CompletableFuture<T> start(Supplier<CompletableFuture<T>> read) {
        try {
            return read.get();
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /** Counts {@code bytes} of requested reads against this connection, pausing it if needed. */
    private void reserve(long bytes) {
        pendingBytes += bytes;
        updateAutoRead();
    }

    private void unreserve(long bytes) {
        pendingBytes -= bytes;
        updateAutoRead();
    }

    /**
     * Reads requests only while few bytes are pending and the outbound buffer has
     * room. Requests read while the server is busy wait in {@link ReadBudget}, holding
     * no memory.
     */
    private void updateAutoRead() {
        boolean read = ctx.channel().isWritable() && pendingBytes < MAX_PENDING_BYTES;
        if (ctx.channel().config().isAutoRead() != read) {
            ctx.channel().config().setAutoRead(read);
        }
    }

    /** Sends the telemetry record for a file this client no longer has open. */
    private void report(Open o, String status) {
        if (telemetry == null) {
            return;
        }
        String origin = "";
        String path = o.path;
        String key = "";
        try {
            RequestPath rp = RequestPath.parse(o.path);
            origin = rp.host() + ":" + rp.port();
            path = rp.path();
            key = rp.cacheKey().id();
        } catch (IllegalArgumentException e) {
            // not an embedded origin URL (local files): report the path as given
        }
        String host = ctx.channel().remoteAddress() instanceof InetSocketAddress a
                ? a.getAddress().getHostAddress() : String.valueOf(ctx.channel().remoteAddress());
        String dn = ctx.channel().attr(GsiLoginHandler.CLIENT_DN).get();
        telemetry.record(new TransferRecord(host, dn == null ? "" : dn, origin, path, key,
                o.file.info().size(), o.bytesOut, o.file.bytesFromDisk(), o.file.bytesFromOrigin(),
                o.readOps, o.readvOps, o.readvElements, o.errors,
                (System.nanoTime() - o.openedNanos) / 1_000_000, status));
    }

    private void onLoop(Runnable r) {
        if (ctx.executor().inEventLoop()) {
            r.run();
        } else {
            ctx.executor().execute(r);
        }
    }

    private void fail(XrootdRequest msg, Throwable err) {
        while ((err instanceof CompletionException || err instanceof UncheckedIOException)
                && err.getCause() != null) {
            err = err.getCause();
        }
        // Messages for I/O errors are generic: they could name paths on this host.
        int code;
        String text;
        if (err instanceof XrootdException x) {
            code = x.getError();
            text = x.getMessage();
        } else if (err instanceof NoSuchFileException) {
            code = kXR_NotFound;
            text = "no such file or directory";
        } else if (err instanceof IllegalArgumentException) {
            code = kXR_ArgInvalid;
            text = err.getMessage();
        } else if (err instanceof IOException) {
            code = kXR_IOError;
            text = "I/O error";
        } else {
            log.error("{} failed", msg, err);
            code = kXR_ServerError;
            text = "internal server error";
        }
        log.debug("{} failed: {}", msg, err.toString());
        if (ctx.channel().isActive()) {
            respond(ctx, withError(ctx, msg, code, text));
        }
    }

    private static FileStatus status(FileInfo info) {
        return new FileStatus(0, info.size(), kXR_readable, info.modTime());
    }

}
