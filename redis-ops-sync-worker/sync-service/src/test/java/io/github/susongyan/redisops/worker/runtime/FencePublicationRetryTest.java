package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RedisErrorException;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** The retry budget of one fence publication (ADR-040 §2), with the waits recorded instead of slept. */
class FencePublicationRetryTest {
    private static final TargetCommandSession.FencePublication PUBLISHED = new TargetCommandSession.FencePublication(
            new TargetFence("epoch", 2, "runtime-1", "worker-1", Instant.EPOCH), Optional.empty());

    private final List<Duration> waits = new ArrayList<>();
    private final List<String> events = new ArrayList<>();
    private final LeaseGuard leaseGuard = new LeaseGuard(Duration.ZERO);
    private final AtomicInteger attempts = new AtomicInteger();
    private final AtomicInteger reopens = new AtomicInteger();

    @Test
    void transientRefusalIsWaitedOutAndRetriedOnAFreshSession() throws Exception {
        FencePublicationRetry retry = retry(refusedTimes(2, "CLUSTERDOWN The cluster is down"));

        assertSame(PUBLISHED, retry.publish());

        assertEquals(3, attempts.get());
        assertEquals(List.of(Duration.ofSeconds(1), Duration.ofSeconds(2)), waits);
        assertEquals(2, reopens.get());
        assertEquals(List.of("TARGET_FENCE_REFUSED attempt=1 error=CLUSTERDOWN",
                "TARGET_FENCE_REFUSED attempt=2 error=CLUSTERDOWN"), events);
    }

    @Test
    void refusalThroughTheWholeBudgetBlocksInsteadOfFailing() {
        FencePublicationRetry retry = retry(refusedTimes(Integer.MAX_VALUE, "CLUSTERDOWN Hash slot not served"));

        SyncBlockedException blocked = assertThrows(SyncBlockedException.class, retry::publish);

        assertEquals("BLOCKED_TARGET_UNREACHABLE", blocked.reason());
        assertEquals(1 + FencePublicationRetry.MAX_REFUSED_RETRIES, attempts.get());
        assertEquals(List.of(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(4),
                Duration.ofSeconds(8)), waits);
        assertEquals(FencePublicationRetry.MAX_REFUSED_RETRIES, reopens.get());
        assertEquals("TARGET_FENCE_REFUSED attempt=" + FencePublicationRetry.MAX_REFUSED_RETRIES
                + " error=CLUSTERDOWN", events.get(events.size() - 1));
    }

    @Test
    void permanentRefusalIsNotRetried() {
        FencePublicationRetry retry = retry(refusedTimes(Integer.MAX_VALUE, "WRONGTYPE Operation against a key "
                + "holding the wrong kind of value"));

        RedisErrorException refused = assertThrows(RedisErrorException.class, retry::publish);

        assertEquals(TargetErrorClass.PERMANENT, refused.errorClass());
        assertTrue(refused.errorText().startsWith("WRONGTYPE"));
        assertEquals(1, attempts.get());
        assertTrue(waits.isEmpty());
        assertTrue(events.isEmpty());
        assertEquals(0, reopens.get());
    }

    @Test
    void lostReplyCostsOneReopenAndOneMoreAttempt() throws Exception {
        AtomicInteger lost = new AtomicInteger();
        FencePublicationRetry retry = new FencePublicationRetry(() -> {
            if (lost.incrementAndGet() == 1)
                throw new IOException("Connection reset");
            attempts.incrementAndGet();
            return PUBLISHED;
        }, this::reopen, leaseGuard, events::add, this::record);

        assertSame(PUBLISHED, retry.publish());

        assertEquals(1, reopens.get());
        assertTrue(waits.isEmpty());
    }

    @Test
    void secondLostReplyIsTheCallersAnswer() {
        FencePublicationRetry retry = new FencePublicationRetry(() -> {
            attempts.incrementAndGet();
            throw new IOException("Connection reset");
        }, this::reopen, leaseGuard, events::add, this::record);

        assertThrows(IOException.class, retry::publish);

        assertEquals(2, attempts.get());
        assertEquals(1, reopens.get());
    }

    @Test
    void aReopenThatFailsDuringTheWaitIsNotAVerdict() throws Exception {
        FencePublicationRetry retry = new FencePublicationRetry(refusedTimes(1, "LOADING Redis is loading the "
                + "dataset in memory"), () -> {
                    if (reopens.incrementAndGet() == 1)
                        throw new IllegalStateException("target Cluster has no owner for slot 0");
                }, leaseGuard, events::add, this::record);

        assertSame(PUBLISHED, retry.publish());

        assertEquals(2, attempts.get());
        // One reopen per refusal: the one that failed here was not retried, the next attempt
        // ran on the session as it was.
        assertEquals(1, reopens.get());
    }

    @Test
    void aReopenThatStaysUnreachableDuringTheWaitKeepsTheRefusalBudget() throws Exception {
        FencePublicationRetry retry = new FencePublicationRetry(refusedTimes(1, "OOM command not allowed when "
                + "used memory > 'maxmemory'."), () -> {
                    reopens.incrementAndGet();
                    throw new IOException("Connection refused");
                }, leaseGuard, events::add, this::record);

        assertSame(PUBLISHED, retry.publish());

        assertEquals(2, attempts.get());
    }

    @Test
    void aRevokedLeaseEndsTheWaitWithLeaseLost() {
        FencePublicationRetry retry = new FencePublicationRetry(() -> {
            attempts.incrementAndGet();
            leaseGuard.revoke();
            throw refused("CLUSTERDOWN The cluster is down");
        }, this::reopen, leaseGuard, events::add);

        assertThrows(LeaseGuard.LeaseLostException.class, retry::publish);

        assertEquals(1, attempts.get());
    }

    private FencePublicationRetry retry(FencePublicationRetry.Attempt script) {
        return new FencePublicationRetry(script, this::reopen, leaseGuard, events::add, this::record);
    }

    private void reopen() {
        reopens.incrementAndGet();
    }

    private void record(Duration duration, LeaseGuard guard) {
        waits.add(duration);
    }

    /** Refuses the first {@code times} attempts with the given error text, publishes on the rest. */
    private FencePublicationRetry.Attempt refusedTimes(int times, String errorText) {
        return () -> {
            if (attempts.incrementAndGet() <= times)
                throw refused(errorText);
            return PUBLISHED;
        };
    }

    private static RedisErrorException refused(String errorText) {
        return new RedisErrorException("WATCH", errorText);
    }
}
