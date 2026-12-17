package org.atlasml.ixcache.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.atlasml.ixcache.cache.Range;
import org.dcache.xrootd.protocol.XrootdProtocol;
import org.dcache.xrootd.protocol.messages.OpenRequest;
import org.dcache.xrootd.protocol.messages.ReadRequest;
import org.dcache.xrootd.security.SigningPolicy;
import org.dcache.xrootd.security.TLSSessionInfo;
import org.dcache.xrootd.util.ServerProtocolFlags;
import org.junit.jupiter.api.Test;

/** When a client connection stops reading requests. */
class ClientBackpressureTest {

    final Deque<CompletableFuture<List<ByteBuffer>>> reads = new ArrayDeque<>();
    final AtomicLong pendingAll = new AtomicLong();

    @Test
    void severalReadsAtOnceWhileMemoryIsFree() {
        EmbeddedChannel ch = connect();
        read(ch);
        assertTrue(ch.config().isAutoRead());
        assertEquals(1000, pendingAll.get());
        finishRead(ch);
        assertEquals(0, pendingAll.get());
    }

    @Test
    void oneReadAtATimeWhenAllClientsTogetherHaveTooMuchPending() {
        EmbeddedChannel ch = connect();
        pendingAll.set(ClientHandler.MAX_PENDING_BYTES_ALL);
        assertTrue(ch.config().isAutoRead());
        read(ch);
        assertFalse(ch.config().isAutoRead());
        finishRead(ch);
        assertTrue(ch.config().isAutoRead(), "must go on although others still have much pending");
        assertEquals(ClientHandler.MAX_PENDING_BYTES_ALL, pendingAll.get());
    }

    @Test
    void failedReadsGiveTheirBytesBack() {
        EmbeddedChannel ch = connect();
        read(ch);
        reads.poll().completeExceptionally(new java.io.IOException("no"));
        ch.runPendingTasks();
        assertEquals(0, pendingAll.get());
    }

    private EmbeddedChannel connect() {
        Backend backend = new Backend() {
            @Override
            public CompletableFuture<OpenFile> open(String path, String opaque) {
                return CompletableFuture.completedFuture(new OpenFile() {
                    @Override
                    public FileInfo info() {
                        return new FileInfo(1 << 20, 1);
                    }

                    @Override
                    public CompletableFuture<List<ByteBuffer>> readv(List<Range> ranges) {
                        reads.add(new CompletableFuture<>());
                        return reads.peekLast();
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
        ClientHandler handler = new ClientHandler(backend, Optional.empty(), null, pendingAll);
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

    private static void read(EmbeddedChannel ch) {
        ByteBuf b = Unpooled.buffer().writeShort(2).writeShort(XrootdProtocol.kXR_read).writeInt(0)
                .writeLong(0).writeInt(1000).writeInt(0);
        ch.writeInbound(new ReadRequest(b));
    }

    private void finishRead(EmbeddedChannel ch) {
        reads.poll().complete(List.of(ByteBuffer.allocate(1000)));
        ch.runPendingTasks();
    }
}
