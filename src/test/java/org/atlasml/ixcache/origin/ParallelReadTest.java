package org.atlasml.ixcache.origin;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;

import org.atlasml.ixcache.cache.Range;
import org.atlasml.ixcache.server.Backend;
import org.atlasml.ixcache.server.FileInfo;
import org.atlasml.ixcache.server.OpenFile;
import org.atlasml.ixcache.server.ServerConfig;
import org.atlasml.ixcache.server.XrootdServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Reads spread over several connections, from an origin that (like real ones)
 * serves the reads of one open one after another, and can be made to fail.
 */
@Timeout(60)
class ParallelReadTest {

    private static final int BLOCK = 4096;

    @TempDir
    Path dir;

    final byte[] content = new byte[8 * 1024 * 1024];
    final SerialOrigin files = new SerialOrigin();
    XrootdServer origin;
    OriginBackend backend;
    String url;

    @BeforeEach
    void start() throws Exception {
        new Random(3).nextBytes(content);
        Files.createDirectories(dir.resolve("ca"));
        origin = XrootdServer.start(new ServerConfig(0, ServerConfig.Auth.NONE, null, null, dir.resolve("ca"),
                Optional.empty()), files);
        url = "/root://127.0.0.1:" + origin.localAddress().getPort() + "//data/f.bin";
    }

    @AfterEach
    void stop() {
        backend.close();
        origin.close();
    }

    @Test
    void manyRangesUseSeveralConnections() throws Exception {
        connect(100, 16);
        files.msPerRange = 5;
        try (OpenFile f = open()) {
            long t0 = System.nanoTime();
            check(f, 256);
            long ms = (System.nanoTime() - t0) / 1_000_000;
            assertEquals(16, files.opens.get());
            assertEquals(16, connections());
            assertTrue(ms < 900, "took " + ms + " ms; one connection needs at least 1280");
            check(f, 256);
            assertEquals(16, files.opens.get(), "the extra opens are kept");
        }
        waitForNoOpenFiles();
    }

    @Test
    void fewRangesUseOneConnection() throws Exception {
        connect(100, 16);
        try (OpenFile f = open()) {
            check(f, 7);
            assertEquals(1, files.opens.get());
        }
    }

    @Test
    void extrasStayWithinTheServerLimit() throws Exception {
        connect(3, 16);
        try (OpenFile f = open(); OpenFile g = open()) {
            CompletableFuture<?> a = start(f, 256);
            CompletableFuture<?> b = start(g, 256);
            a.get();
            b.get();
            assertEquals(3, connections());
            assertEquals(3, files.opens.get());
        }
        waitForNoOpenFiles();
    }

    @Test
    void filesShareConnectionsOnlyAtTheLimit() throws Exception {
        connect(3, 1);
        List<OpenFile> open = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            open.add(open());
            assertEquals(Math.min(i, 3), connections());
        }
        for (OpenFile f : open) {
            check(f, 50);
        }
        open.forEach(OpenFile::close);
        waitForNoOpenFiles();
        open().close();
        assertEquals(3, connections(), "unused connections are used again");
    }

    @Test
    void failedExtraOpensDoNotFailTheRead() throws Exception {
        connect(100, 16);
        files.failOpen = n -> n > 1;
        try (OpenFile f = open()) {
            check(f, 256);
        }
        waitForNoOpenFiles();
    }

    @Test
    void failedExtraReadsAreReadOverTheMainConnection() throws Exception {
        connect(100, 16);
        files.msPerRange = 1;
        files.failRead = n -> n % 2 == 0; // the main open is number 1
        try (OpenFile f = open()) {
            check(f, 256);
            check(f, 256);
        }
        waitForNoOpenFiles();
    }

    @Test
    void failedMainReadFailsTheRead() throws Exception {
        connect(100, 16);
        files.failRead = n -> n == 1;
        try (OpenFile f = open()) {
            assertThrows(ExecutionException.class, () -> start(f, 256).get());
        }
        waitForNoOpenFiles();
    }

    private void connect(int perServer, int perFile) throws Exception {
        backend = new OriginBackend(new OriginConfig(Optional.empty(), dir.resolve("ca"), Duration.ofSeconds(5),
                Duration.ofSeconds(20), perServer, perFile, 8, 4, 2, Duration.ofMinutes(1)));
    }

    private OpenFile open() throws Exception {
        return backend.open(url, "").get(30, TimeUnit.SECONDS);
    }

    private int connections() {
        return backend.connections("127.0.0.1", origin.localAddress().getPort());
    }

    private void check(OpenFile f, int count) throws Exception {
        start(f, count).get(30, TimeUnit.SECONDS);
    }

    /** Reads {@code count} scattered ranges and compares them with the file. */
    private CompletableFuture<Void> start(OpenFile f, int count) {
        List<Range> ranges = new ArrayList<>();
        int step = content.length / count;
        for (int i = 0; i < count; i++) {
            ranges.add(new Range((long) i * step + i, BLOCK - i));
        }
        return f.readv(ranges).thenAccept(data -> {
            for (int i = 0; i < count; i++) {
                assertArrayEquals(slice(ranges.get(i)), data.get(i).array(), "range " + i);
            }
        });
    }

    private byte[] slice(Range r) {
        byte[] b = new byte[r.length()];
        System.arraycopy(content, (int) r.offset(), b, 0, b.length);
        return b;
    }

    private void waitForNoOpenFiles() throws InterruptedException {
        for (int i = 0; i < 500 && files.open.get() > 0; i++) {
            Thread.sleep(10);
        }
        assertEquals(0, files.open.get(), "files left open at the origin");
    }

    /** Serves {@link #content} under any name. Opens are numbered from 1. */
    private final class SerialOrigin implements Backend {

        final AtomicInteger opens = new AtomicInteger();
        final AtomicInteger open = new AtomicInteger();
        volatile int msPerRange;
        volatile IntPredicate failOpen = n -> false;
        volatile IntPredicate failRead = n -> false;

        @Override
        public CompletableFuture<FileInfo> stat(String path, String opaque) {
            return CompletableFuture.completedFuture(new FileInfo(content.length, 1));
        }

        @Override
        public CompletableFuture<OpenFile> open(String path, String opaque) {
            int n = opens.incrementAndGet();
            if (failOpen.test(n)) {
                return CompletableFuture.failedFuture(new IOException("no"));
            }
            open.incrementAndGet();
            return CompletableFuture.completedFuture(new OpenFile() {
                private CompletableFuture<?> last = CompletableFuture.completedFuture(null);

                @Override
                public FileInfo info() {
                    return new FileInfo(content.length, 1);
                }

                @Override
                public synchronized CompletableFuture<List<ByteBuffer>> readv(List<Range> ranges) {
                    CompletableFuture<List<ByteBuffer>> f = last.thenApplyAsync(v -> {
                        if (failRead.test(n)) {
                            throw new UncheckedIOException(new IOException("bad disk"));
                        }
                        return ranges.stream().map(r -> ByteBuffer.wrap(slice(r))).toList();
                    }, CompletableFuture.delayedExecutor((long) msPerRange * ranges.size(), TimeUnit.MILLISECONDS));
                    last = f.exceptionally(e -> null);
                    return f;
                }

                @Override
                public void close() {
                    open.decrementAndGet();
                }
            });
        }
    }
}
