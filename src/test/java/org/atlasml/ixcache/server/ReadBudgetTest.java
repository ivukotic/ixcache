package org.atlasml.ixcache.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

class ReadBudgetTest {

    final ReadBudget budget = new ReadBudget(100);

    @Test
    void grantsWhatFits() {
        assertTrue(budget.acquire(60).isDone());
        assertTrue(budget.acquire(40).isDone());
        CompletableFuture<Void> third = budget.acquire(1);
        assertFalse(third.isDone());
        assertEquals(100, budget.used());
        budget.release(40);
        assertTrue(third.isDone());
        assertEquals(61, budget.used());
    }

    @Test
    void grantsInOrderSoLargeReadsAreNotStarved() {
        budget.acquire(90);
        CompletableFuture<Void> large = budget.acquire(50);
        CompletableFuture<Void> small = budget.acquire(5);
        assertFalse(small.isDone(), "must not pass the read waiting before it");
        budget.release(90);
        assertTrue(large.isDone());
        assertTrue(small.isDone());
        assertEquals(55, budget.used());
    }

    @Test
    void readLargerThanTheBudgetGoesAlone() {
        budget.acquire(10);
        CompletableFuture<Void> huge = budget.acquire(500);
        assertFalse(huge.isDone());
        budget.release(10);
        assertTrue(huge.isDone());
        assertFalse(budget.acquire(1).isDone());
        budget.release(500);
        assertEquals(1, budget.used());
    }

    @Test
    void cancellingTheHeadLetsTheRestGo() {
        budget.acquire(80);
        CompletableFuture<Void> large = budget.acquire(50);
        CompletableFuture<Void> small = budget.acquire(10);
        assertTrue(budget.cancel(large));
        assertFalse(large.isDone(), "cancel leaves completing it to the caller");
        assertTrue(small.isDone());
        assertEquals(90, budget.used());
        assertEquals(0, budget.waiting());
    }

    @Test
    void cancellingAGrantedReadDoesNothing() {
        CompletableFuture<Void> g = budget.acquire(10);
        assertFalse(budget.cancel(g));
        assertEquals(10, budget.used());
    }
}
