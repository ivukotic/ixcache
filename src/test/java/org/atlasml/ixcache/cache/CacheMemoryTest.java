package org.atlasml.ixcache.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;

import io.netty.buffer.AbstractByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** What the cache does with direct memory, in particular when there is none left. */
@Timeout(30)
class CacheMemoryTest {

    static final int BS = 64 * 1024;

    @TempDir
    Path root;

    final TestAllocator memory = new TestAllocator();
    final FakeOrigin origin = new FakeOrigin(100L * BS);
    Cache cache;
    CacheHandle file;

    @BeforeEach
    void open() throws Exception {
        cache = Cache.open(CacheConfig.defaults(root, 1L << 30), Executors.newVirtualThreadPerTaskExecutor(), memory);
        file = cache.acquire(new CacheKey("k"), "root://o//f", origin.size);
    }

    @AfterEach
    void close() throws Exception {
        file.close();
        cache.close();
    }

    @Test
    void takesNoMemoryWhileWaitingForTheOrigin() throws Exception {
        origin.gate = new CompletableFuture<>();
        CompletableFuture<ReadResult> f = file.readv(List.of(new Range(0, 100), new Range(5L * BS, 100)), origin);
        Thread.sleep(100);
        assertEquals(0, memory.buffers.size());
        origin.gate.complete(null);
        CacheTest.assertData(0, 100, f.join().data().get(0));
        CacheTest.assertData(5L * BS, 100, f.join().data().get(1));
    }

    @Test
    void failedAllocationReleasesTheOthers() {
        memory.fail = n -> n == 3;
        CompletableFuture<ReadResult> f = file.readv(
                List.of(new Range(0, 100), new Range(200, 100), new Range(400, 100)), origin);
        assertInstanceOf(OutOfMemoryError.class, assertThrows(CompletionException.class, f::join).getCause());
        assertTrue(memory.buffers.get(0).refCnt() == 0 && memory.buffers.get(1).refCnt() == 0, "leaked");
    }

    @Test
    void blocksNotWrittenForLackOfMemoryAreFetchedAgain() throws Exception {
        memory.fail = n -> true; // neither the read nor the disk write gets a buffer
        assertThrows(CompletionException.class, () -> file.read(0, 100, origin).join());
        memory.fail = n -> false;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (cache.usedBytes() == 0 && System.nanoTime() < deadline) { // a block stuck in flight never gets there
            CacheTest.release(file.read(0, 100, origin).join());
            Thread.sleep(10);
        }
        assertEquals(BS, cache.usedBytes());
        assertEquals(2, origin.requests.size());
    }

    /** Fails the n-th allocation (from 1) on demand, and remembers the others. */
    private static final class TestAllocator extends AbstractByteBufAllocator {

        final List<ByteBuf> buffers = new CopyOnWriteArrayList<>();
        volatile IntPredicate fail = n -> false;
        private int count;

        TestAllocator() {
            super(true);
        }

        @Override
        protected synchronized ByteBuf newDirectBuffer(int initialCapacity, int maxCapacity) {
            if (fail.test(++count)) {
                throw new OutOfMemoryError("test");
            }
            ByteBuf b = UnpooledByteBufAllocator.DEFAULT.directBuffer(initialCapacity, maxCapacity);
            buffers.add(b);
            return b;
        }

        @Override
        protected ByteBuf newHeapBuffer(int initialCapacity, int maxCapacity) {
            return UnpooledByteBufAllocator.DEFAULT.heapBuffer(initialCapacity, maxCapacity);
        }

        @Override
        public boolean isDirectBufferPooled() {
            return false;
        }
    }
}
