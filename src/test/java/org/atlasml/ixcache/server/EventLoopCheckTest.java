package org.atlasml.ixcache.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;

import io.netty.channel.DefaultEventLoopGroup;
import io.netty.util.concurrent.EventExecutor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class EventLoopCheckTest {

    private final DefaultEventLoopGroup loops = new DefaultEventLoopGroup(16);
    private final CountDownLatch unblock = new CountDownLatch(1);

    @AfterEach
    void stop() {
        unblock.countDown();
        loops.shutdownGracefully(0, 0, java.util.concurrent.TimeUnit.SECONDS).syncUninterruptibly();
    }

    @Test
    void idleLoopsAreResponsive() {
        assertEquals(0, XrootdServer.unresponsive(loops, false, Duration.ofSeconds(2)));
    }

    @Test
    void blockedLoopsAreCountedWithinOneTimeout() {
        int blocked = 0;
        for (EventExecutor loop : loops) {
            if (blocked++ < 3) {
                loop.execute(() -> {
                    try {
                        unblock.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
        }
        long start = System.nanoTime();
        int stuck = XrootdServer.unresponsive(loops, false, Duration.ofMillis(300));
        Duration took = Duration.ofNanos(System.nanoTime() - start);

        assertEquals(3, stuck);
        // In turn, three blocked loops would take three timeouts.
        assertTrue(took.compareTo(Duration.ofMillis(600)) < 0, "took " + took);
    }

    @Test
    void shuttingDownCountsEveryLoop() {
        assertEquals(16, XrootdServer.unresponsive(loops, true, Duration.ofSeconds(2)));
    }
}
