package org.atlasml.ixcache.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.atlasml.ixcache.cache.Range;
import org.dcache.xrootd.protocol.XrootdProtocol;
import org.dcache.xrootd.protocol.messages.OpenRequest;
import org.dcache.xrootd.protocol.messages.ReadRequest;
import org.dcache.xrootd.protocol.messages.ReadVRequest;
import org.dcache.xrootd.security.SigningPolicy;
import org.dcache.xrootd.security.TLSSessionInfo;
import org.dcache.xrootd.util.ServerProtocolFlags;
import org.junit.jupiter.api.Test;

/** When a client connection stops reading requests, and when reads wait for memory. */
class ClientBackpressureTest {

    static final int READ = 1000;

    /** Backend reads started and not finished, oldest first. */
    final Deque<CompletableFuture<List<ByteBuffer>>> reads = new ArrayDeque<>();
    /** Room for two reads at a time. */
    final ReadBudget budget = new ReadBudget(2 * READ);

    @Test
    void severalReadsAtOnceWhileMemoryIsFree() {
        EmbeddedChannel ch = connect();
        read(ch);
        read(ch);
        assertTrue(ch.config().isAutoRead());
        assertEquals(2, reads.size());
        assertEquals(2 * READ, budget.used());
        finishRead(ch);
        finishRead(ch);
        assertEquals(0, budget.used());
    }

    @Test
    void connectionStopsReadingRequestsPastItsOwnLimit() {
        EmbeddedChannel ch = connect();
        readBytes(ch, (int) ClientHandler.MAX_PENDING_BYTES);
        assertFalse(ch.config().isAutoRead());
    }

    @Test
    void manyClientsCannotStartMoreThanTheBudget() {
        // Each connection has nothing pending; before, each could add one read past the limit.
        List<EmbeddedChannel> chs = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            EmbeddedChannel ch = connect();
            read(ch);
            assertTrue(ch.config().isAutoRead(), "a waiting read holds no memory");
            chs.add(ch);
        }
        assertEquals(2, reads.size());
        assertEquals(2 * READ, budget.used());
        assertEquals(8, budget.waiting());

        int finished = 0;
        while (!reads.isEmpty()) {
            finishRead(chs.get(finished++));
            chs.forEach(EmbeddedChannel::runPendingTasks); // waiting reads start on their own loops
            assertTrue(budget.used() <= 2 * READ);
        }
        assertEquals(10, finished);
        assertEquals(0, budget.used());
        assertEquals(0, budget.waiting());
    }

    @Test
    void vectorReadsWaitToo() {
        EmbeddedChannel a = connect();
        EmbeddedChannel b = connect();
        readv(a, 2);
        readv(b, 2);
        assertEquals(1, reads.size(), "one vector read fills the budget");
        finishRead(a);
        b.runPendingTasks();
        assertEquals(1, reads.size());
        finishRead(b);
        assertEquals(0, budget.used());
    }

    @Test
    void closedClientGivesUpItsWaitingRead() {
        EmbeddedChannel a = connect();
        EmbeddedChannel b = connect();
        EmbeddedChannel c = connect();
        read(a);
        read(a);
        read(b);
        read(c);
        assertEquals(2, budget.waiting());
        b.close();
        assertEquals(1, budget.waiting());
        finishRead(a);
        b.runPendingTasks();
        c.runPendingTasks();
        assertEquals(2, reads.size(), "a's second read and c's, not b's");
        assertEquals(2 * READ, budget.used());
    }

    @Test
    void failedReadsGiveTheirBytesBack() {
        EmbeddedChannel ch = connect();
        read(ch);
        reads.poll().completeExceptionally(new java.io.IOException("no"));
        ch.runPendingTasks();
        assertEquals(0, budget.used());
    }

    private EmbeddedChannel connect() {
        Backend backend = new Backend() {
            @Override
            public CompletableFuture<OpenFile> open(String path, String opaque) {
                return CompletableFuture.completedFuture(new OpenFile() {
                    @Override
                    public FileInfo info() {
                        return new FileInfo(1 << 30, 1);
                    }

                    @Override
                    public CompletableFuture<List<ByteBuffer>> readv(List<Range> ranges) {
                        CompletableFuture<List<ByteBuffer>> f = new CompletableFuture<>();
                        reads.add(f);
                        pendingRanges.add(ranges);
                        return f;
                    }

                    @Override
                    public void close() {
                    }
                });
            }

            @Override
            public CompletableFuture<FileInfo> stat(String path, String opaque) {
                throw new UnsupportedOperationException();
            }
        };
        ClientHandler handler = new ClientHandler(backend, Optional.empty(), null, budget);
        handler.setTlsSessionInfo(new TLSSessionInfo(new ServerProtocolFlags(XrootdProtocol.kXR_isServer)));
        handler.setSigningPolicy(new SigningPolicy());
        EmbeddedChannel ch = new EmbeddedChannel(handler) { // xrootd4j needs an IP address
            @Override
            protected SocketAddress remoteAddress0() {
                return new InetSocketAddress("127.0.0.1", 1);
            }

            @Override
            protected SocketAddress localAddress0() {
                return new InetSocketAddress("127.0.0.1", 2);
            }
        };
        byte[] path = "/f".getBytes(StandardCharsets.US_ASCII);
        ByteBuf b = Unpooled.buffer().writeShort(1).writeShort(XrootdProtocol.kXR_open).writeShort(0)
                .writeShort(XrootdProtocol.kXR_open_read).writeZero(12).writeInt(path.length).writeBytes(path);
        ch.writeInbound(new OpenRequest(b));
        ch.runPendingTasks();
        return ch;
    }

    final Deque<List<Range>> pendingRanges = new ArrayDeque<>();

    private static void read(EmbeddedChannel ch) {
        readBytes(ch, READ);
    }

    private static void readBytes(EmbeddedChannel ch, int bytes) {
        ByteBuf b = Unpooled.buffer().writeShort(2).writeShort(XrootdProtocol.kXR_read).writeInt(0)
                .writeLong(0).writeInt(bytes).writeInt(0);
        ch.writeInbound(new ReadRequest(b));
    }

    /** A vector read of {@code n} elements of {@link #READ} bytes each. */
    private static void readv(EmbeddedChannel ch, int n) {
        ByteBuf b = Unpooled.buffer().writeShort(3).writeShort(XrootdProtocol.kXR_readv).writeZero(16)
                .writeInt(16 * n);
        for (int i = 0; i < n; i++) {
            b.writeInt(0).writeInt(READ).writeLong((long) i * READ); // fhandle, length, offset
        }
        ch.writeInbound(new ReadVRequest(b));
    }

    /** Completes the oldest backend read and lets {@code ch} send its reply. */
    private void finishRead(EmbeddedChannel ch) {
        List<Range> ranges = pendingRanges.poll();
        reads.poll().complete(ranges.stream().map(r -> ByteBuffer.allocate(r.length())).toList());
        ch.runPendingTasks();
    }
}
