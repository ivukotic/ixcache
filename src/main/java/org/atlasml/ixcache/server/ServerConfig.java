package org.atlasml.ixcache.server;

import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

import io.netty.util.internal.PlatformDependent;
import org.atlasml.ixcache.cache.CacheConfig;

/**
 * Front-end settings, read from the environment.
 *
 * @param port        TCP port clients connect to ({@code IXCACHE_PORT})
 * @param auth        client authentication ({@code IXCACHE_AUTH}: {@code none} or {@code gsi})
 * @param hostCert    PEM host certificate presented to GSI clients ({@code IXCACHE_HOSTCERT})
 * @param hostKey     PEM key for {@code hostCert} ({@code IXCACHE_HOSTKEY})
 * @param caDir       trusted CA certificates and CRLs ({@code X509_CERT_DIR})
 * @param localRoot   if set, serve files from this directory instead of origins
 *                    ({@code IXCACHE_LOCAL_ROOT}); for testing only
 * @param site        site name answered to {@code query config sitename}
 *                    ({@code IXCACHE_SITE}); the heartbeat container checks it
 * @param readMemory  bytes of client reads the server works on at once, all clients
 *                    together ({@code IXCACHE_READ_MEMORY}: bytes, with K/M/G/T, or a
 *                    percentage of the JVM's direct memory); further reads wait. Each
 *                    read's reply is assembled in direct memory, so this must leave room
 *                    for disk writes and the allocator's overhead. 0 means the default,
 *                    half of direct memory.
 */
public record ServerConfig(int port, Auth auth, Path hostCert, Path hostKey, Path caDir,
        Optional<Path> localRoot, Optional<String> site, long readMemory) {

    public static final int DEFAULT_PORT = 1092;

    public ServerConfig {
        if (readMemory < 0) {
            throw new IllegalArgumentException("readMemory must not be negative: " + readMemory);
        }
    }

    /** With the default read memory. */
    public ServerConfig(int port, Auth auth, Path hostCert, Path hostKey, Path caDir, Optional<Path> localRoot,
            Optional<String> site) {
        this(port, auth, hostCert, hostKey, caDir, localRoot, site, 0);
    }

    /** Without a site name. */
    public ServerConfig(int port, Auth auth, Path hostCert, Path hostKey, Path caDir, Optional<Path> localRoot) {
        this(port, auth, hostCert, hostKey, caDir, localRoot, Optional.empty());
    }

    /** {@link #readMemory}, or its default when that is 0. */
    public long readMemoryOrDefault() {
        return readMemory > 0 ? readMemory : PlatformDependent.maxDirectMemory() / 2;
    }

    /** How clients authenticate. */
    public enum Auth {
        /** No client authentication, as in native XCache. */
        NONE,
        /** Mandatory GSI; needs a host certificate matching the name clients use. */
        GSI
    }

    public static ServerConfig fromEnv(Map<String, String> env) {
        return new ServerConfig(
                Integer.parseInt(env.getOrDefault("IXCACHE_PORT", String.valueOf(DEFAULT_PORT))),
                parseAuth(env.getOrDefault("IXCACHE_AUTH", "none")),
                Path.of(env.getOrDefault("IXCACHE_HOSTCERT", "/etc/grid-security/hostcert.pem")),
                Path.of(env.getOrDefault("IXCACHE_HOSTKEY", "/etc/grid-security/hostkey.pem")),
                Path.of(env.getOrDefault("X509_CERT_DIR", "/etc/grid-security/certificates")),
                Optional.ofNullable(env.get("IXCACHE_LOCAL_ROOT")).filter(s -> !s.isBlank()).map(Path::of),
                Optional.ofNullable(env.get("IXCACHE_SITE")).map(String::trim).filter(s -> !s.isEmpty()),
                Optional.ofNullable(env.get("IXCACHE_READ_MEMORY")).filter(s -> !s.isBlank())
                        .map(s -> parseReadMemory(s, PlatformDependent.maxDirectMemory())).orElse(0L));
    }

    /** Parses {@code 12G}, {@code 12884901888} or {@code 75%} (of {@code maxDirect}). */
    static long parseReadMemory(String s, long maxDirect) {
        String t = s.trim();
        long bytes;
        try {
            if (t.endsWith("%")) {
                double pct = Double.parseDouble(t.substring(0, t.length() - 1).trim());
                if (!(pct > 0 && pct <= 100)) {
                    throw new IllegalArgumentException("percentage out of range");
                }
                bytes = (long) (maxDirect * pct / 100);
            } else {
                bytes = CacheConfig.parseBytes(t);
            }
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("IXCACHE_READ_MEMORY must be a size such as 12G or a percentage "
                    + "of direct memory such as 75%, not '" + s + "'", e);
        }
        if (bytes <= 0) {
            throw new IllegalArgumentException("IXCACHE_READ_MEMORY must be positive, not '" + s + "'");
        }
        return bytes;
    }

    private static Auth parseAuth(String s) {
        try {
            return Auth.valueOf(s.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("IXCACHE_AUTH must be none or gsi, not '" + s + "'");
        }
    }
}
