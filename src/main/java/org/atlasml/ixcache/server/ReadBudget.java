package org.atlasml.ixcache.server;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Bytes of client reads the server works on at once, across all connections.
 * Each read's reply is assembled in direct memory, so the bytes of all reads
 * between their start and the end of their reply's write must stay within what
 * the server can allocate.
 *
 * <p>A read that does not fit waits, holding no memory, and reads start in the
 * order they asked: a large one is not passed over for ever by smaller ones. A
 * read larger than the whole budget starts when no other read is running.
 */
final class ReadBudget {

    private final long max;
    private long used; // guarded by this
    private final ArrayDeque<Waiter> waiting = new ArrayDeque<>(); // guarded by this

    private record Waiter(long bytes, CompletableFuture<Void> grant) {
    }

    ReadBudget(long max) {
        if (max <= 0) {
            throw new IllegalArgumentException("budget must be positive: " + max);
        }
        this.max = max;
    }

    /**
     * Completes once {@code bytes} are granted; give them back with
     * {@link #release}. The future may complete on the thread of another
     * reader's release.
     */
    CompletableFuture<Void> acquire(long bytes) {
        CompletableFuture<Void> grant = new CompletableFuture<>();
        synchronized (this) {
            if (!waiting.isEmpty() || !fits(bytes)) {
                waiting.add(new Waiter(bytes, grant));
                return grant;
            }
            used += bytes;
        }
        grant.complete(null);
        return grant;
    }

    void release(long bytes) {
        List<CompletableFuture<Void>> granted;
        synchronized (this) {
            used -= bytes;
            granted = grantWaiting();
        }
        granted.forEach(g -> g.complete(null));
    }

    /**
     * Withdraws a {@code grant} still waiting, without completing it. False if it was
     * granted already (or is unknown): its bytes must then be released as usual.
     */
    boolean cancel(CompletableFuture<Void> grant) {
        List<CompletableFuture<Void>> granted;
        synchronized (this) {
            if (!waiting.removeIf(w -> w.grant() == grant)) {
                return false;
            }
            granted = grantWaiting(); // the withdrawn one may have held up the rest
        }
        granted.forEach(g -> g.complete(null));
        return true;
    }

    /** Bytes granted and not yet released. */
    synchronized long used() {
        return used;
    }

    /** Reads waiting for their bytes. */
    synchronized int waiting() {
        return waiting.size();
    }

    private boolean fits(long bytes) {
        return used == 0 || used + bytes <= max;
    }

    /** Takes the waiters at the head of the queue that now fit. Call with the lock held. */
    private List<CompletableFuture<Void>> grantWaiting() {
        List<CompletableFuture<Void>> granted = new ArrayList<>();
        while (!waiting.isEmpty() && fits(waiting.peek().bytes())) {
            Waiter w = waiting.poll();
            used += w.bytes();
            granted.add(w.grant());
        }
        return granted;
    }
}
