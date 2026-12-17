package org.atlasml.ixcache.origin;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.netty.channel.EventLoopGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Connections to origins, up to {@link OriginConfig#maxConnsPerServer()} per
 * host:port. Origins serve the reads of one connection one after another, so
 * a connection is given to one user (an open file, or a request that needs
 * none) at a time; only at the limit are connections shared. Unused ones are
 * closed after {@link OriginConfig#idleTimeout()}.
 */
final class OriginPool implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(OriginPool.class);

    private final EventLoopGroup group;
    private final OriginConfig cfg;
    private final GsiClient gsi;
    private final Map<String, List<Slot>> servers = new HashMap<>(); // guarded by this
    private final ScheduledFuture<?> reaper;

    /** One connection, possibly still being made. Guarded by the pool. */
    private static final class Slot {
        final CompletableFuture<OriginConnection> conn;
        int users;
        long idleSinceNanos;

        Slot(CompletableFuture<OriginConnection> conn) {
            this.conn = conn;
        }

        boolean isDead() {
            return conn.isCompletedExceptionally() || (conn.isDone() && !conn.join().isActive());
        }

        int outstanding() {
            return conn.isDone() && !conn.isCompletedExceptionally() ? conn.join().outstanding() : 0;
        }
    }

    /** The right to use a connection, until released. */
    final class Lease {
        private final Slot slot;
        private final OriginConnection conn;
        private final AtomicBoolean released = new AtomicBoolean();

        private Lease(Slot slot, OriginConnection conn) {
            this.slot = slot;
            this.conn = conn;
        }

        OriginConnection conn() {
            return conn;
        }

        /** Returns false if it was released before. */
        boolean release() {
            if (!released.compareAndSet(false, true)) {
                return false;
            }
            unuse(slot);
            return true;
        }
    }

    /** No unused connection is left for an optional extra one. */
    static final class NoSpareConnectionException extends IOException {
        private static final long serialVersionUID = 1L;

        NoSpareConnectionException(String server) {
            super("all connections to origin " + server + " are in use");
        }
    }

    OriginPool(EventLoopGroup group, OriginConfig cfg, GsiClient gsi) {
        this.group = group;
        this.cfg = cfg;
        this.gsi = gsi;
        this.reaper = group.scheduleWithFixedDelay(this::closeIdle, 60, 60, TimeUnit.SECONDS);
    }

    /**
     * A logged-in connection to {@code host:port}: an unused one, else a new
     * one, else (at the limit) the one with the fewest users. With {@code spare}
     * it fails with {@link NoSpareConnectionException} rather than share.
     */
    CompletableFuture<Lease> acquire(String host, int port, boolean spare) {
        Slot slot;
        synchronized (this) {
            slot = choose(host, port, spare);
            if (slot == null) {
                return CompletableFuture.failedFuture(new NoSpareConnectionException(host + ":" + port));
            }
            slot.users++;
        }
        return slot.conn.thenApply(c -> new Lease(slot, c));
    }

    private Slot choose(String host, int port, boolean spare) {
        List<Slot> slots = servers.computeIfAbsent(host + ":" + port, k -> new ArrayList<>());
        slots.removeIf(Slot::isDead);
        Slot unused = null;
        Slot shared = null;
        for (Slot s : slots) {
            if (s.users == 0) {
                // The last one used, so that surplus connections become idle and close.
                if (unused == null || s.idleSinceNanos - unused.idleSinceNanos > 0) {
                    unused = s;
                }
            } else if (shared == null || s.users < shared.users
                    || (s.users == shared.users && s.outstanding() < shared.outstanding())) {
                shared = s;
            }
        }
        if (unused != null) {
            return unused;
        }
        if (slots.size() < cfg.maxConnsPerServer()) {
            Slot s = new Slot(OriginConnection.connect(group, host, port, cfg, gsi));
            slots.add(s);
            return s;
        }
        return spare ? null : shared;
    }

    private synchronized void unuse(Slot s) {
        if (--s.users == 0) {
            s.idleSinceNanos = System.nanoTime();
        }
    }

    /** Connections to {@code host:port}, including those being made. */
    synchronized int size(String host, int port) {
        return servers.getOrDefault(host + ":" + port, List.of()).size();
    }

    private void closeIdle() {
        long limit = cfg.idleTimeout().toNanos();
        long now = System.nanoTime();
        List<OriginConnection> idle = new ArrayList<>();
        synchronized (this) {
            for (List<Slot> slots : servers.values()) {
                slots.removeIf(s -> {
                    if (s.isDead()) {
                        return true;
                    }
                    if (s.users == 0 && now - s.idleSinceNanos > limit) {
                        idle.add(s.conn.join());
                        return true;
                    }
                    return false;
                });
            }
            servers.values().removeIf(List::isEmpty);
        }
        for (OriginConnection c : idle) {
            log.debug("closing idle connection to origin {}", c);
            c.close();
        }
    }

    @Override
    public synchronized void close() {
        reaper.cancel(false);
        for (List<Slot> slots : servers.values()) {
            for (Slot s : slots) {
                s.conn.thenAccept(OriginConnection::close);
            }
        }
        servers.clear();
    }
}
