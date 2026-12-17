package org.atlasml.ixcache.origin;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/**
 * Origin client settings.
 *
 * @param proxy              service proxy for GSI to origins ({@code X509_USER_PROXY});
 *                           without it only origins that need no authentication work
 * @param caDir              trusted CA certificates ({@code X509_CERT_DIR})
 * @param connectTimeout     TCP connect timeout
 * @param requestTimeout     how long one request may wait for its reply
 * @param maxConnsPerServer  most connections to one origin server (host:port)
 * @param maxConnsPerFile    most connections one open file reads over; 1 turns parallel reads off
 * @param parallelRanges     fewest ranges in a read for which a file uses more than one connection
 * @param maxRedirects       redirects followed for one open or stat
 * @param maxWaits           kXR_wait replies honoured for one request
 * @param idleTimeout        unused connections are closed after this long
 */
public record OriginConfig(
        Optional<Path> proxy,
        Path caDir,
        Duration connectTimeout,
        Duration requestTimeout,
        int maxConnsPerServer,
        int maxConnsPerFile,
        int parallelRanges,
        int maxRedirects,
        int maxWaits,
        Duration idleTimeout) {

    public OriginConfig {
        if (maxConnsPerServer < 1 || maxConnsPerFile < 1 || parallelRanges < 2) {
            throw new IllegalArgumentException("need at least 1 origin connection per server and per file, "
                    + "and at least 2 ranges for a parallel read");
        }
    }

    public static OriginConfig fromEnv(Map<String, String> env) {
        return new OriginConfig(
                Optional.ofNullable(env.get("X509_USER_PROXY")).filter(s -> !s.isBlank()).map(Path::of),
                Path.of(env.getOrDefault("X509_CERT_DIR", "/etc/grid-security/certificates")),
                Duration.ofSeconds(10),
                Duration.ofSeconds(Long.parseLong(env.getOrDefault("IXCACHE_ORIGIN_TIMEOUT", "120"))),
                Integer.parseInt(env.getOrDefault("IXCACHE_ORIGIN_CONNS", "100")),
                Integer.parseInt(env.getOrDefault("IXCACHE_ORIGIN_CONNS_PER_FILE", "16")),
                Integer.parseInt(env.getOrDefault("IXCACHE_ORIGIN_PARALLEL_RANGES", "8")),
                16,
                10,
                Duration.ofMinutes(5));
    }
}
