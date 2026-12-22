package org.atlasml.ixcache.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;

import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.api.Test;

class ServerConfigTest {

    static final long G = 1L << 30;

    @Test
    void readMemoryAsSize() {
        assertEquals(12 * G, ServerConfig.parseReadMemory("12G", 16 * G));
        assertEquals(12 * G, ServerConfig.parseReadMemory(" 12g ", 16 * G));
        assertEquals(1000, ServerConfig.parseReadMemory("1000", 16 * G));
    }

    @Test
    void readMemoryAsPercentageOfDirectMemory() {
        assertEquals(12 * G, ServerConfig.parseReadMemory("75%", 16 * G));
        assertEquals(16 * G, ServerConfig.parseReadMemory("100 %", 16 * G));
    }

    @Test
    void badReadMemoryIsRefused() {
        for (String s : new String[] {"0", "-1G", "0%", "150%", "lots", "%"}) {
            assertThrows(IllegalArgumentException.class, () -> ServerConfig.parseReadMemory(s, 16 * G), s);
        }
    }

    @Test
    void readMemoryDefaultsToHalfOfDirectMemory() {
        ServerConfig cfg = ServerConfig.fromEnv(Map.of());
        assertEquals(0, cfg.readMemory());
        assertEquals(PlatformDependent.maxDirectMemory() / 2, cfg.readMemoryOrDefault());
        assertEquals(3 * G, ServerConfig.fromEnv(Map.of("IXCACHE_READ_MEMORY", "3G")).readMemoryOrDefault());
    }
}
