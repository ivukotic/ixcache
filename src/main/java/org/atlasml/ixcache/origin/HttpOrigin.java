package org.atlasml.ixcache.origin;

import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_IOError;
import static org.dcache.xrootd.protocol.XrootdProtocol.kXR_NotAuthorized;

import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.security.GeneralSecurityException;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509ExtendedKeyManager;
import javax.net.ssl.X509TrustManager;

import org.atlasml.ixcache.path.RequestPath;
import org.atlasml.ixcache.server.FileInfo;
import org.atlasml.ixcache.server.OpenFile;
import org.dcache.xrootd.core.XrootdException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads files from HTTP(S)/WebDAV origins ({@code /https://host/path},
 * {@code /davs://host/path}; {@code dav}/{@code davs} are aliases of
 * {@code http}/{@code https}). TLS uses the service proxy as client
 * certificate and the grid CA directory for trust.
 *
 * <p>An open looks up the file's location once (dCache doors redirect to a
 * pool) and keeps the connection that did it, because dCache ends the
 * redirect's validity when its last connection closes. Reads are single-range
 * GETs, in parallel over several connections: in benchmarks against ATLAS
 * WebDAV endpoints that was much faster than one multi-range GET.
 */
final class HttpOrigin implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(HttpOrigin.class);
    private static final DateTimeFormatter HTTP_DATE = DateTimeFormatter.RFC_1123_DATE_TIME;

    private final OriginConfig cfg;
    private final SSLSocketFactory tls;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final ConcurrentHashMap<String, Semaphore> perServer = new ConcurrentHashMap<>();

    HttpOrigin(OriginConfig cfg, Optional<ProxyCredential> proxy, X509TrustManager trust) {
        this.cfg = cfg;
        try {
            SSLContext ctx = SSLContext.getInstance("TLS");
            KeyManager[] keys = proxy.map(p -> new KeyManager[] {new ProxyKeyManager(p)}).orElse(null);
            ctx.init(keys, new TrustManager[] {new GridOrPublicTrust(trust)}, null);
            this.tls = ctx.getSocketFactory();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("cannot set up TLS for HTTP origins", e);
        }
    }

    /** The URL to request for {@code rp}, with {@code cgi} as its query. */
    static URI url(RequestPath rp, String cgi) {
        String scheme = switch (rp.scheme()) {
            case "https", "davs" -> "https";
            default -> "http";
        };
        String s = scheme + "://" + hostForUrl(rp.host()) + ":" + rp.port() + encodePath(rp.path())
                + (cgi.isEmpty() ? "" : "?" + cgi);
        try {
            return new URI(s);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("bad origin URL " + s, e);
        }
    }

    private static String hostForUrl(String host) {
        return host.contains(":") && !host.startsWith("[") ? "[" + host + "]" : host;
    }

    /** Percent-encodes characters that may not appear in a URL path; keeps existing escapes. */
    private static String encodePath(String path) {
        StringBuilder sb = new StringBuilder();
        for (byte b : path.getBytes(StandardCharsets.UTF_8)) {
            int c = b & 0xff;
            if (c > 0x20 && c < 0x7f && "\"<>\\^`{|}#?".indexOf(c) < 0) {
                sb.append((char) c);
            } else {
                sb.append('%').append(String.format("%02X", c));
            }
        }
        return sb.toString();
    }

    CompletableFuture<OpenFile> open(RequestPath rp, String cgi) {
        URI url;
        try {
            url = url(rp, cgi);
        } catch (IllegalArgumentException e) {
            return CompletableFuture.failedFuture(e);
        }
        return CompletableFuture.supplyAsync(() -> {
            try {
                Located l = locate(url);
                return (OpenFile) new HttpFile(this, url, l);
            } catch (IOException e) {
                throw new java.util.concurrent.CompletionException(forClient(e));
            }
        }, executor);
    }

    CompletableFuture<FileInfo> stat(RequestPath rp, String cgi) {
        return open(rp, cgi).thenApply(f -> {
            try {
                return f.info();
            } finally {
                f.close();
            }
        });
    }

    /**
     * Where a file is, after redirects: the URL to read from, a connection to it
     * (to keep), the file's size and modification time, and whether a redirect
     * was followed.
     */
    record Located(URI target, HttpConnection conn, FileInfo info, boolean redirected) {
    }

    /** Follows redirects from {@code url} with a one-byte GET. */
    Located locate(URI url) throws IOException {
        URI u = url;
        for (int hop = 0; hop <= cfg.maxRedirects(); hop++) {
            URI here = u;
            HttpConnection c = connect(u);
            boolean keep = false;
            try {
                HttpConnection.Response r = withPermit(u, () -> c.get(here, 0, 0, 1));
                int s = r.status();
                if (s == 301 || s == 302 || s == 303 || s == 307 || s == 308) {
                    String loc = r.header("location");
                    if (loc == null || loc.isEmpty()) {
                        throw new XrootdException(kXR_IOError, "origin " + u + ": redirect without Location");
                    }
                    URI next = u.resolve(loc.trim());
                    log.debug("{} redirected to {}", u, next.getScheme() + "://" + next.getAuthority());
                    u = next;
                    continue;
                }
                String type = r.header("content-type");
                if ((s == 200 || s == 206) && type != null
                        && type.toLowerCase(java.util.Locale.ROOT).startsWith("text/html")) {
                    // e.g. a CERNBox or dCache web-interface URL instead of the file's own URL
                    throw new XrootdException(kXR_IOError, "origin " + u.getScheme() + "://" + u.getAuthority()
                            + u.getRawPath() + " returned a web page (text/html), not file data: "
                            + "is this the URL of a web interface?");
                }
                long size;
                if (s == 206) {
                    size = totalFromContentRange(u, r.header("content-range"));
                } else if (s == 416 && r.header("content-range") != null
                        && r.header("content-range").trim().endsWith("/0")) {
                    size = 0; // an empty file has no byte 0
                } else if (s == 200) {
                    // Only fine if the whole file is that one byte (or empty).
                    if (r.body().length > 1 || !c.reusable()) {
                        throw new XrootdException(kXR_IOError, "origin " + u + " ignores Range requests");
                    }
                    size = r.body().length;
                } else {
                    throw statusError(u, r);
                }
                keep = true;
                return new Located(u, c, new FileInfo(size, lastModified(r)), hop > 0);
            } catch (XrootdException e) {
                throw new XrootdIOException(e);
            } finally {
                if (!keep) {
                    c.close();
                }
            }
        }
        throw new XrootdIOException(new XrootdException(kXR_IOError, "too many redirects opening " + url));
    }

    HttpConnection connect(URI u) throws IOException {
        try {
            return HttpConnection.open(u, tls, cfg.connectTimeout(), cfg.requestTimeout());
        } catch (IOException e) {
            throw new IOException("cannot connect to origin " + u.getScheme() + "://" + u.getAuthority() + ": "
                    + e.getMessage(), e);
        }
    }

    interface Call<T> {
        T run() throws IOException;
    }

    /** Runs {@code call} holding one of the server's request slots. */
    <T> T withPermit(URI u, Call<T> call) throws IOException {
        Semaphore s = perServer.computeIfAbsent(u.getHost().toLowerCase() + ":" + HttpConnection.port(u),
                k -> new Semaphore(cfg.maxConnsPerServer(), true));
        try {
            s.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted waiting for a connection to " + u.getHost(), e);
        }
        try {
            return call.run();
        } finally {
            s.release();
        }
    }

    /** {@code bytes a-b/total} -> total. */
    static long totalFromContentRange(URI u, String cr) throws XrootdException {
        if (cr != null) {
            int slash = cr.lastIndexOf('/');
            if (slash >= 0) {
                try {
                    return Long.parseLong(cr.substring(slash + 1).trim());
                } catch (NumberFormatException e) {
                    // fall through
                }
            }
        }
        throw new XrootdException(kXR_IOError, "origin " + u + " does not report the file size (Content-Range: "
                + cr + ")");
    }

    /** {@code bytes a-b/total} -> a, or -1. */
    static long firstFromContentRange(String cr) {
        if (cr == null) {
            return -1;
        }
        String s = cr.trim();
        if (s.startsWith("bytes")) {
            s = s.substring(5).trim();
        }
        int dash = s.indexOf('-');
        try {
            return dash > 0 ? Long.parseLong(s.substring(0, dash).trim()) : -1;
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private static long lastModified(HttpConnection.Response r) {
        String lm = r.header("last-modified");
        if (lm == null) {
            return 0;
        }
        try {
            return ZonedDateTime.parse(lm.trim(), HTTP_DATE).toEpochSecond();
        } catch (RuntimeException e) {
            return 0;
        }
    }

    /** The error a client should see for an unexpected reply. */
    static IOException statusError(URI u, HttpConnection.Response r) {
        String where = u.getScheme() + "://" + u.getAuthority() + u.getRawPath();
        String text = new String(r.body(), 0, Math.min(r.body().length, 200), StandardCharsets.UTF_8)
                .replaceAll("<[^>]*>", " ").replaceAll("\\s+", " ").trim();
        String msg = "origin " + where + ": HTTP " + r.status() + " " + r.reason()
                + (text.isEmpty() ? "" : " (" + text + ")");
        return switch (r.status()) {
            case 404, 410 -> new NoSuchFileException(u.getRawPath(), null, msg);
            case 401, 403 -> new XrootdIOException(new XrootdException(kXR_NotAuthorized, msg));
            default -> new HttpStatusException(r.status(), msg);
        };
    }

    /** What a client should get for {@code e}: origin errors keep their message. */
    static Throwable forClient(Throwable e) {
        if (e instanceof XrootdIOException x) {
            return x.xrootd();
        }
        if (e instanceof IOException io && !(e instanceof NoSuchFileException) && io.getMessage() != null) {
            // Origin errors name the origin, not paths on this host: safe to pass on.
            return new XrootdException(kXR_IOError, io.getMessage());
        }
        return e;
    }

    /** An unexpected HTTP status. */
    static final class HttpStatusException extends IOException {
        final int status;

        HttpStatusException(int status, String msg) {
            super(msg);
            this.status = status;
        }
    }

    /** Carries an {@link XrootdException} (which is checked) through IO code. */
    static final class XrootdIOException extends IOException {
        XrootdIOException(XrootdException e) {
            super(e.getMessage(), e);
        }

        XrootdException xrootd() {
            return (XrootdException) getCause();
        }
    }

    ExecutorService executor() {
        return executor;
    }

    OriginConfig config() {
        return cfg;
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }

    /**
     * Trusts server certificates from the grid CA directory (IGTF) and, failing
     * that, the JDK's public CAs: some WebDAV servers (CERNBox, EOS web) use
     * public certificates. Host names are checked by TLS itself.
     */
    private static final class GridOrPublicTrust implements X509TrustManager {
        private final X509TrustManager grid;
        private final X509TrustManager pub;

        GridOrPublicTrust(X509TrustManager grid) {
            this.grid = grid;
            X509TrustManager p = null;
            try {
                javax.net.ssl.TrustManagerFactory f = javax.net.ssl.TrustManagerFactory.getInstance(
                        javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
                f.init((java.security.KeyStore) null);
                for (TrustManager t : f.getTrustManagers()) {
                    if (t instanceof X509TrustManager x) {
                        p = x;
                    }
                }
            } catch (GeneralSecurityException e) {
                log.warn("JDK CA certificates unavailable, trusting only the grid CAs: {}", e.toString());
            }
            this.pub = p;
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType)
                throws java.security.cert.CertificateException {
            try {
                grid.checkServerTrusted(chain, authType);
            } catch (java.security.cert.CertificateException e) {
                if (pub == null) {
                    throw e;
                }
                try {
                    pub.checkServerTrusted(chain, authType);
                } catch (java.security.cert.CertificateException e2) {
                    e2.addSuppressed(e);
                    throw new java.security.cert.CertificateException(
                            "server certificate not issued by a grid or public CA: " + e.getMessage(), e2);
                }
            }
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType)
                throws java.security.cert.CertificateException {
            throw new java.security.cert.CertificateException("not a server");
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
        }
    }

    /**
     * Presents the service proxy as TLS client certificate, re-reading it when
     * the file changes (the x509 sidecar renews it).
     */
    private static final class ProxyKeyManager extends X509ExtendedKeyManager {
        private static final String ALIAS = "proxy";
        private final ProxyCredential proxy;

        ProxyKeyManager(ProxyCredential proxy) {
            this.proxy = proxy;
        }

        private Optional<org.dcache.xrootd.plugins.authn.gsi.SerializableX509Credential> cred() {
            try {
                return Optional.of(proxy.get());
            } catch (IOException e) {
                log.warn("no client certificate for HTTPS origins: {}", e.getMessage());
                return Optional.empty();
            }
        }

        private String alias(String[] keyTypes) {
            return cred().filter(c -> keyTypes == null
                    || Arrays.asList(keyTypes).contains(c.getPrivateKey().getAlgorithm())).map(c -> ALIAS)
                    .orElse(null);
        }

        @Override
        public String chooseClientAlias(String[] keyType, Principal[] issuers, Socket socket) {
            return alias(keyType);
        }

        @Override
        public String chooseEngineClientAlias(String[] keyType, Principal[] issuers, SSLEngine engine) {
            return alias(keyType);
        }

        @Override
        public String[] getClientAliases(String keyType, Principal[] issuers) {
            String a = alias(new String[] {keyType});
            return a == null ? null : new String[] {a};
        }

        @Override
        public X509Certificate[] getCertificateChain(String alias) {
            return cred().map(c -> c.getCertChain()).orElse(null);
        }

        @Override
        public PrivateKey getPrivateKey(String alias) {
            return cred().map(c -> c.getPrivateKey()).orElse(null);
        }

        @Override
        public String[] getServerAliases(String keyType, Principal[] issuers) {
            return null;
        }

        @Override
        public String chooseServerAlias(String keyType, Principal[] issuers, Socket socket) {
            return null;
        }
    }
}
