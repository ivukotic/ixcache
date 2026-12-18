package org.atlasml.ixcache.origin;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.atlasml.ixcache.cache.Range;
import org.atlasml.ixcache.server.FileInfo;
import org.atlasml.ixcache.server.OpenFile;
import org.dcache.xrootd.core.XrootdException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * HTTP origins against a local HTTP server that behaves like a dCache door
 * and pool: {@code /door/...} redirects to {@code /pool/<token>/...}, and a
 * token can be made to expire, as dCache does.
 */
class HttpOriginTest {

    @TempDir
    static Path dir;

    static byte[] content;
    static HttpServer server;
    static OriginBackend backend;
    static String base;
    static final Set<String> validTokens = ConcurrentHashMap.newKeySet();
    static final AtomicInteger tokens = new AtomicInteger();
    static final AtomicInteger poolGets = new AtomicInteger();
    static volatile String lastDoorQuery;
    static final Pattern RANGE = Pattern.compile("bytes=(\\d+)-(\\d+)");

    @BeforeAll
    static void start() throws Exception {
        content = new byte[20 * 1024 * 1024 + 123];
        new Random(11).nextBytes(content);
        Files.createDirectories(dir.resolve("ca"));

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/door/", ex -> {
            String name = ex.getRequestURI().getPath().substring("/door/".length());
            if (!name.equals("f.bin")) {
                send(ex, 404, "no such file".getBytes(), null);
                return;
            }
            lastDoorQuery = ex.getRequestURI().getRawQuery();
            String token = "t" + tokens.incrementAndGet();
            validTokens.add(token);
            ex.getResponseHeaders().add("Location", "/pool/" + token + "/" + name
                    + (ex.getRequestURI().getRawQuery() == null ? "" : "?" + ex.getRequestURI().getRawQuery()));
            send(ex, 307, new byte[0], null);
        });
        server.createContext("/pool/", ex -> {
            String[] p = ex.getRequestURI().getPath().split("/");
            if (!validTokens.contains(p[2])) {
                send(ex, 307, "Request is no longer valid".getBytes(), null);
                return;
            }
            poolGets.incrementAndGet();
            serveRange(ex, content);
        });
        server.createContext("/plain/f.bin", ex -> serveRange(ex, content));
        server.createContext("/norange/f.bin", ex -> send(ex, 200, content, null));
        server.createContext("/html/f.bin", ex -> {
            ex.getResponseHeaders().add("Content-Type", "text/html");
            serveRange(ex, "<html>web app</html>".getBytes());
        });
        server.createContext("/denied/f.bin", ex -> send(ex, 403, "<h1>Forbidden</h1>".getBytes(), null));
        server.start();

        backend = new OriginBackend(new OriginConfig(Optional.empty(), dir.resolve("ca"),
                Duration.ofSeconds(5), Duration.ofSeconds(20), 50, 8, 8, 4, 2, Duration.ofMinutes(1)));
        base = "127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterAll
    static void stop() {
        backend.close();
        server.stop(0);
    }

    static void serveRange(HttpExchange ex, byte[] data) throws IOException {
        String r = ex.getRequestHeaders().getFirst("Range");
        Matcher m = r == null ? null : RANGE.matcher(r);
        if (m == null || !m.matches()) {
            send(ex, 200, data, null);
            return;
        }
        long a = Long.parseLong(m.group(1));
        long b = Math.min(Long.parseLong(m.group(2)), data.length - 1);
        if (a >= data.length) {
            send(ex, 416, new byte[0], "bytes */" + data.length);
            return;
        }
        byte[] part = java.util.Arrays.copyOfRange(data, (int) a, (int) b + 1);
        send(ex, 206, part, "bytes " + a + "-" + b + "/" + data.length);
    }

    static void send(HttpExchange ex, int status, byte[] body, String contentRange) throws IOException {
        if (contentRange != null) {
            ex.getResponseHeaders().add("Content-Range", contentRange);
        }
        ex.getResponseHeaders().add("Last-Modified", "Wed, 17 Dec 2025 10:00:00 GMT");
        ex.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(body);
        }
    }

    static byte[] bytes(ByteBuffer b) {
        byte[] a = new byte[b.remaining()];
        b.duplicate().get(a);
        return a;
    }

    static Throwable cause(ExecutionException e) {
        Throwable t = e.getCause();
        while (t instanceof java.util.concurrent.CompletionException && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    @Test
    void readsRangesThroughRedirect() throws Exception {
        for (String scheme : List.of("http", "dav")) {
            try (OpenFile f = backend.open("/" + scheme + "://" + base + "/door/f.bin", "").get(30, TimeUnit.SECONDS)) {
                assertEquals(content.length, f.info().size());
                assertEquals(1765965600L, f.info().modTime());
                Random r = new Random(3);
                List<Range> ranges = new ArrayList<>();
                long off = 0;
                while (ranges.size() < 100) {
                    off += r.nextInt(200_000);
                    int len = 1 + r.nextInt(70_000);
                    if (off + len > content.length) {
                        break;
                    }
                    ranges.add(new Range(off, len));
                    // some ranges follow each other directly, and are read with one GET
                    off += len + (r.nextBoolean() ? 0 : r.nextInt(1000));
                }
                List<ByteBuffer> data = f.readv(ranges).get(30, TimeUnit.SECONDS);
                assertEquals(ranges.size(), data.size());
                for (int i = 0; i < ranges.size(); i++) {
                    Range g = ranges.get(i);
                    assertArrayEquals(java.util.Arrays.copyOfRange(content, (int) g.offset(), (int) g.end()),
                            bytes(data.get(i)), "range " + i);
                }
            }
        }
    }

    @Test
    void readsWholeFileInPieces() throws Exception {
        try (OpenFile f = backend.open("/http://" + base + "/plain/f.bin", "").get(30, TimeUnit.SECONDS)) {
            List<ByteBuffer> data = f.readv(List.of(new Range(0, content.length))).get(30, TimeUnit.SECONDS);
            assertArrayEquals(content, bytes(data.get(0)));
            assertEquals(content.length, f.bytesFromOrigin());
        }
    }

    @Test
    void statGivesSize() throws Exception {
        FileInfo i = backend.stat("/http://" + base + "/door/f.bin", "").get(30, TimeUnit.SECONDS);
        assertEquals(content.length, i.size());
    }

    @Test
    void looksUpAgainWhenRedirectExpires() throws Exception {
        try (OpenFile f = backend.open("/http://" + base + "/door/f.bin", "").get(30, TimeUnit.SECONDS)) {
            int before = tokens.get();
            validTokens.clear(); // dCache ended the transfer
            List<ByteBuffer> data = f.readv(List.of(new Range(1000, 5000), new Range(900_000, 10))).get(30,
                    TimeUnit.SECONDS);
            assertArrayEquals(java.util.Arrays.copyOfRange(content, 1000, 6000), bytes(data.get(0)));
            assertArrayEquals(java.util.Arrays.copyOfRange(content, 900_000, 900_010), bytes(data.get(1)));
            assertTrue(tokens.get() > before, "redirect was looked up again");
        }
    }

    @Test
    void missingFileIsNotFound() {
        ExecutionException e = assertThrows(ExecutionException.class,
                () -> backend.open("/https://" + base + "/door/nope.bin", "").get(30, TimeUnit.SECONDS));
        // https to a plain-HTTP server fails in TLS; over http it is a 404
        e = assertThrows(ExecutionException.class,
                () -> backend.open("/http://" + base + "/door/nope.bin", "").get(30, TimeUnit.SECONDS));
        assertInstanceOf(NoSuchFileException.class, cause(e));
    }

    @Test
    void serverIgnoringRangeIsAnError() {
        ExecutionException e = assertThrows(ExecutionException.class,
                () -> backend.open("/http://" + base + "/norange/f.bin", "").get(30, TimeUnit.SECONDS));
        XrootdException x = assertInstanceOf(XrootdException.class, cause(e));
        assertTrue(x.getMessage().contains("ignores Range"), x.getMessage());
    }

    @Test
    void webPageIsNotFileData() {
        ExecutionException e = assertThrows(ExecutionException.class,
                () -> backend.open("/http://" + base + "/html/f.bin", "").get(30, TimeUnit.SECONDS));
        XrootdException x = assertInstanceOf(XrootdException.class, cause(e));
        assertTrue(x.getMessage().contains("web page"), x.getMessage());
    }

    @Test
    void connectionFailureNamesOrigin() {
        // https to a plain-HTTP server: the TLS handshake fails
        ExecutionException e = assertThrows(ExecutionException.class,
                () -> backend.open("/https://" + base + "/plain/f.bin", "").get(30, TimeUnit.SECONDS));
        XrootdException x = assertInstanceOf(XrootdException.class, cause(e));
        assertTrue(x.getMessage().contains("cannot connect to origin https://" + base), x.getMessage());
    }

    @Test
    void forbiddenIsNotAuthorizedWithMessage() {
        ExecutionException e = assertThrows(ExecutionException.class,
                () -> backend.open("/http://" + base + "/denied/f.bin", "").get(30, TimeUnit.SECONDS));
        XrootdException x = assertInstanceOf(XrootdException.class, cause(e));
        assertEquals(org.dcache.xrootd.protocol.XrootdProtocol.kXR_NotAuthorized, x.getError());
        assertTrue(x.getMessage().contains("HTTP 403") && x.getMessage().contains("Forbidden"), x.getMessage());
    }

    @Test
    void opaqueIsSentAsQuery() throws Exception {
        try (OpenFile f = backend.open("/http://" + base + "/door/f.bin?authz=abc", "xrdcl.unzip=1&x=y")
                .get(30, TimeUnit.SECONDS)) {
            assertTrue(f.toString().startsWith("http://" + base + "/door/f.bin"));
            assertEquals("authz=abc&x=y", lastDoorQuery);
            assertEquals(content.length, f.info().size());
        }
    }
}
