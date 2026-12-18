package org.atlasml.ixcache.origin;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

/**
 * One HTTP/1.1 keep-alive connection to an origin, used by one thread at a time.
 * Blocking: callers run on virtual threads. Only what ranged GETs need is
 * implemented (Content-Length and chunked bodies, no compression).
 */
final class HttpConnection implements AutoCloseable {

    /** Most bytes of an error or redirect body kept (the rest is skipped). */
    private static final int MAX_OTHER_BODY = 64 * 1024;
    private static final int MAX_LINE = 16 * 1024;
    private static final int MAX_HEADERS = 200;

    /** A reply. Header names are lower case. */
    record Response(int status, String reason, Map<String, String> headers, byte[] body) {

        String header(String name) {
            return headers.get(name);
        }
    }

    final String scheme;
    final String host;
    final int port;
    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;
    private boolean reusable = true;

    private HttpConnection(String scheme, String host, int port, Socket socket) throws IOException {
        this.scheme = scheme;
        this.host = host;
        this.port = port;
        this.socket = socket;
        this.in = new BufferedInputStream(socket.getInputStream(), 64 * 1024);
        this.out = socket.getOutputStream();
    }

    /** Connects to the server of {@code url} ({@code http} or {@code https}). */
    static HttpConnection open(URI url, SSLSocketFactory tls, Duration connectTimeout, Duration readTimeout)
            throws IOException {
        String scheme = url.getScheme();
        String host = url.getHost();
        int port = port(url);
        Socket s = new Socket();
        try {
            s.setTcpNoDelay(true);
            s.connect(new InetSocketAddress(host, port), (int) connectTimeout.toMillis());
            s.setSoTimeout((int) readTimeout.toMillis());
            if (scheme.equals("https")) {
                SSLSocket ssl = (SSLSocket) tls.createSocket(s, host, port, true);
                SSLParameters p = ssl.getSSLParameters();
                p.setEndpointIdentificationAlgorithm("HTTPS");
                ssl.setSSLParameters(p);
                ssl.setUseClientMode(true);
                ssl.startHandshake();
                s = ssl;
            } else if (!scheme.equals("http")) {
                throw new IOException("unsupported scheme " + scheme);
            }
            return new HttpConnection(scheme, host, port, s);
        } catch (IOException | RuntimeException e) {
            s.close();
            throw e;
        }
    }

    static int port(URI url) {
        if (url.getPort() >= 0) {
            return url.getPort();
        }
        return url.getScheme().equals("https") ? 443 : 80;
    }

    /** Whether this connection serves {@code url}'s server. */
    boolean serves(URI url) {
        return url.getScheme().equals(scheme) && url.getHost().equalsIgnoreCase(host) && port(url) == port;
    }

    boolean reusable() {
        return reusable && !socket.isClosed();
    }

    /**
     * Sends {@code GET url} for bytes {@code [first, last]} and reads the reply.
     * A 206 body may be at most {@code maxBody} bytes; other bodies are cut to
     * 64 kB. Afterwards the connection can be reused if {@link #reusable()}.
     */
    Response get(URI url, long first, long last, int maxBody) throws IOException {
        if (!serves(url)) {
            throw new IllegalArgumentException(url + " is not on " + this);
        }
        if (!reusable) {
            throw new IOException("connection to " + this + " is not reusable");
        }
        reusable = false; // until the whole reply has been read
        String target = url.getRawPath() == null || url.getRawPath().isEmpty() ? "/" : url.getRawPath();
        if (url.getRawQuery() != null) {
            target += "?" + url.getRawQuery();
        }
        String hostHeader = url.getPort() >= 0 ? host + ":" + port : host;
        String req = "GET " + target + " HTTP/1.1\r\n"
                + "Host: " + hostHeader + "\r\n"
                + "Range: bytes=" + first + "-" + last + "\r\n"
                + "Accept-Encoding: identity\r\n"
                + "User-Agent: ixcache\r\n"
                + "\r\n";
        out.write(req.getBytes(StandardCharsets.ISO_8859_1));
        out.flush();

        String[] sl;
        int status;
        Map<String, String> headers;
        do { // skip interim (1xx) replies
            String statusLine = readLine();
            while (statusLine.isEmpty()) {
                statusLine = readLine();
            }
            sl = statusLine.split(" ", 3);
            if (sl.length < 2 || !sl[0].startsWith("HTTP/1.")) {
                throw new IOException("bad status line from " + this + ": " + statusLine);
            }
            try {
                status = Integer.parseInt(sl[1]);
            } catch (NumberFormatException e) {
                throw new IOException("bad status line from " + this + ": " + statusLine);
            }
            headers = readHeaders();
        } while (status >= 100 && status < 200);
        String reason = sl.length > 2 ? sl[2] : "";

        boolean keepAlive = !"close".equalsIgnoreCase(headers.getOrDefault("connection", ""))
                && !sl[0].equals("HTTP/1.0");
        int limit = status == 206 ? maxBody : MAX_OTHER_BODY;
        byte[] body;
        boolean complete;
        String te = headers.getOrDefault("transfer-encoding", "").toLowerCase(Locale.ROOT);
        if (status == 204 || status == 304) {
            body = new byte[0];
            complete = true;
        } else if (te.contains("chunked")) {
            ByteArrayOutputStream b = new ByteArrayOutputStream();
            complete = readChunked(b, limit, status == 206);
            body = b.toByteArray();
        } else if (headers.containsKey("content-length")) {
            long n;
            try {
                n = Long.parseLong(headers.get("content-length").trim());
            } catch (NumberFormatException e) {
                throw new IOException("bad Content-Length from " + this);
            }
            if (n > limit && status == 206) {
                throw new IOException("reply from " + this + " is " + n + " bytes, expected at most " + maxBody);
            }
            body = in.readNBytes((int) Math.min(n, limit));
            if (body.length < Math.min(n, limit)) {
                throw new EOFException("connection to " + this + " closed in the middle of a reply");
            }
            complete = body.length == n;
        } else {
            // Body runs to the end of the connection.
            body = in.readNBytes(limit);
            keepAlive = false;
            complete = false;
        }
        reusable = keepAlive && complete;
        return new Response(status, reason, headers, body);
    }

    /** Reads a chunked body into {@code b}; returns whether it was read to its end. */
    private boolean readChunked(ByteArrayOutputStream b, int limit, boolean strict) throws IOException {
        while (true) {
            String line = readLine();
            int semi = line.indexOf(';');
            long n;
            try {
                n = Long.parseLong((semi >= 0 ? line.substring(0, semi) : line).trim(), 16);
            } catch (NumberFormatException e) {
                throw new IOException("bad chunk size from " + this + ": " + line);
            }
            if (n == 0) {
                readHeaders(); // trailers
                return true;
            }
            if (b.size() + n > limit) {
                if (strict) {
                    throw new IOException("reply from " + this + " is larger than the " + limit + " bytes expected");
                }
                return false;
            }
            byte[] chunk = in.readNBytes((int) n);
            if (chunk.length < n) {
                throw new EOFException("connection to " + this + " closed in the middle of a reply");
            }
            b.write(chunk);
            readLine(); // CRLF after the chunk
        }
    }

    private Map<String, String> readHeaders() throws IOException {
        Map<String, String> h = new HashMap<>();
        for (int i = 0; ; i++) {
            String line = readLine();
            if (line.isEmpty()) {
                return h;
            }
            if (i >= MAX_HEADERS) {
                throw new IOException("too many headers from " + this);
            }
            int colon = line.indexOf(':');
            if (colon <= 0) {
                continue;
            }
            String name = line.substring(0, colon).trim().toLowerCase(Locale.ROOT);
            String value = line.substring(colon + 1).trim();
            h.merge(name, value, (a, b) -> a + ", " + b);
        }
    }

    private String readLine() throws IOException {
        StringBuilder sb = new StringBuilder();
        while (true) {
            int c = in.read();
            if (c < 0) {
                throw new EOFException("connection to " + this + " closed");
            }
            if (c == '\n') {
                int n = sb.length();
                if (n > 0 && sb.charAt(n - 1) == '\r') {
                    sb.setLength(n - 1);
                }
                return sb.toString();
            }
            if (sb.length() >= MAX_LINE) {
                throw new IOException("line too long from " + this);
            }
            sb.append((char) c);
        }
    }

    @Override
    public void close() {
        reusable = false;
        try {
            socket.close();
        } catch (IOException e) {
            // nothing to do
        }
    }

    @Override
    public String toString() {
        return scheme + "://" + host + ":" + port;
    }
}
