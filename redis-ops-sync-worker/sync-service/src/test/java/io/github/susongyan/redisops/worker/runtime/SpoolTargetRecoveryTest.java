package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.github.susongyan.redisops.worker.runtime.TargetCommandSession.ControlState;
import java.io.EOFException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.FutureTask;
import java.util.concurrent.CountDownLatch;
import java.util.Arrays;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** ADR-059: waiting for a connection must not renew either write budget. */
class SpoolTargetRecoveryTest {
    private static final TargetFence FENCE = new TargetFence("epoch", 2, "runtime", "worker", Instant.EPOCH);
    private static final TargetCheckpoint PREVIOUS = position(1, "before", 10, 1);
    private static final TargetCheckpoint NEXT = position(2, "after", 20, 0);
    private final LeaseGuard lease = new LeaseGuard(Duration.ZERO);
    private final TargetBatchApplier.Batch batch = mock(TargetBatchApplier.Batch.class);
    private final TargetBatchApplier.Reconnect connection = mock(TargetBatchApplier.Reconnect.class);
    private final TargetBatchApplier applier = new TargetBatchApplier(connection, line -> {
    }, (delay, guard) -> {
    });

    SpoolTargetRecoveryTest() {
        lease.grant(Duration.ofMinutes(1));
        when(batch.pendingCommands()).thenReturn(1);
    }

    @Test
    void reconnectAndControlReadMayBothOutlastTheWriteBudget() throws IOException {
        when(batch.readControlState(lease)).thenThrow(new EOFException(), new SocketTimeoutException(),
                new UnknownHostException(), new IOException(new ConnectException())).thenReturn(state(PREVIOUS));
        doThrow(new ConnectException(), new ConnectException(), new ConnectException(), new ConnectException())
                .doNothing().when(connection).reopen();
        assertEquals(NEXT, applyExpectingPendingWrite(false));
        verify(connection, times(8)).reopen();
        verify(batch).send(FENCE, lease);
        verify(batch).writeCursor(NEXT, lease);
    }

    @Test
    void reconnectingPendingNodesDoesNotConsumeOrRenewTheSingleResend() throws IOException {
        when(batch.readControlState(lease)).thenReturn(state(PREVIOUS));
        doThrow(new EOFException()).when(batch).send(FENCE, lease);
        doThrow(new ConnectException(), new ConnectException(), new ConnectException(), new ConnectException())
                .doNothing().when(batch).prepareRetry(lease);
        var blocked = assertThrows(SyncBlockedException.class, () -> applyExpectingPendingWrite(true));
        assertEquals("BLOCKED_TARGET_UNREACHABLE", blocked.reason());
        verify(batch, times(2)).send(FENCE, lease);
        verify(batch, never()).writeCursor(any(), any());
    }

    @Test
    void lostCursorReplyReadsBackTheSubmittedPositionWithoutRepeatingBusiness() throws IOException {
        when(batch.readControlState(lease)).thenReturn(state(PREVIOUS)).thenThrow(new EOFException())
                .thenReturn(state(NEXT));
        doThrow(new SocketTimeoutException()).when(batch).writeCursor(NEXT, lease);
        assertEquals(NEXT, applyExpectingPendingWrite(true));
        verify(batch).send(FENCE, lease);
        verify(batch).writeCursor(NEXT, lease);
    }

    @Test
    void unconfirmedCursorWritesAreStillBounded() throws IOException {
        when(batch.readControlState(lease)).thenReturn(state(PREVIOUS));
        doThrow(new EOFException()).when(batch).writeCursor(NEXT, lease);
        var blocked = assertThrows(SyncBlockedException.class, () -> applyExpectingPendingWrite(true));
        assertEquals("BLOCKED_TARGET_UNREACHABLE", blocked.reason());
        verify(batch).send(FENCE, lease);
        verify(batch, times(1 + TargetBatchApplier.MAX_REBUILDS)).writeCursor(NEXT, lease);
    }

    @Test
    void recoveryRejectsDiscontinuityEvenIfCursorEqualsTheYetUnsubmittedBatch() throws IOException {
        for (TargetCheckpoint unexpected : Arrays.asList(null, position(1, "before", 9, 1),
                position(1, "before", 15, 1), NEXT, position(2, "after", 21, 0),
                position(1, "other", 10, 1), position(1, "before", 10, 0), position(2, "before", 10, 1))) {
            when(batch.readControlState(lease)).thenThrow(new EOFException()).thenReturn(state(unexpected));
            var blocked = assertThrows(SyncBlockedException.class, () -> applyExpectingPendingWrite(false));
            assertEquals("BLOCKED_RESERVED_NAMESPACE", blocked.reason());
        }
        verify(batch, never()).send(any(), any());
        verify(batch, never()).writeCursor(any(), any());
    }

    @Test
    void lostFenceTakesPrecedenceOverMissingCursor() throws IOException {
        when(batch.readControlState(lease)).thenThrow(new EOFException())
                .thenReturn(new ControlState(Optional.empty(), Optional.empty()));
        assertThrows(TargetCommandSession.FencingException.class, () -> applyExpectingPendingWrite(false));
        verify(batch, never()).send(any(), any());
    }

    @Test
    void leaseLossDuringBackoffStopsBeforeReopen() throws IOException {
        when(batch.readControlState(lease)).thenThrow(new EOFException());
        assertThrows(LeaseGuard.LeaseLostException.class,
                () -> applier.apply(batch, NEXT, FENCE, lease, PREVIOUS, (attempt, pending) -> lease.revoke()));
        verifyNoInteractions(connection);
    }

    @Test
    void arbitraryIoFailureDoesNotEnterNetworkWait() throws IOException {
        when(batch.readControlState(lease)).thenThrow(new IOException("invalid response"));
        assertThrows(SyncBlockedException.class, () -> applier.apply(batch, NEXT, FENCE, lease, PREVIOUS,
                (attempt, pending) -> fail("unexpected network wait")));
        verify(connection, times(TargetBatchApplier.MAX_REBUILDS)).reopen();
    }

    @Test
    void outageYieldsThePermitButDoesNotReportAnUnconfirmedSendAsDrained() throws Exception {
        var active = new AtomicInteger(1);
        var paused = new AtomicBoolean(true);
        var sampled = new CountDownLatch(1);
        var recovery = new SpoolTargetRecovery(lease, new Object(), active, paused, () -> false, sampled::countDown);
        var waiting = new FutureTask<Void>(() -> {
            recovery.await(1, true);
            return null;
        });
        Thread.startVirtualThread(waiting);
        try {
            assertTrue(sampled.await(3, TimeUnit.SECONDS));
            assertEquals(0, active.get());
            assertTrue(recovery.unconfirmedWrite());
            assertThrows(java.util.concurrent.TimeoutException.class,
                    () -> waiting.get(1200, TimeUnit.MILLISECONDS));
            paused.set(false);
            waiting.get(3, TimeUnit.SECONDS);
            assertEquals(1, active.get());
            recovery.confirmed(NEXT);
            assertFalse(recovery.unconfirmedWrite());
        } finally {
            waiting.cancel(true);
        }
    }

    @Test
    void losingTheLeaseAndFinishingBothBalanceTheOuterApplyPermit() {
        var active = new AtomicInteger(1);
        var recovery = new SpoolTargetRecovery(lease, new Object(), active, new AtomicBoolean(),
                () -> true, () -> fail("stopping must not retry"));
        assertEquals("BLOCKED_TARGET_UNREACHABLE",
                assertThrows(SyncBlockedException.class, () -> recovery.await(1, false)).reason());
        assertEquals(1, active.get());
        var revoked = new SpoolTargetRecovery(lease, new Object(), active, new AtomicBoolean(),
                () -> false, lease::revoke);
        assertThrows(LeaseGuard.LeaseLostException.class, () -> revoked.await(1, false));
        assertEquals(1, active.get());
    }

    @Test
    void clusterToSingleDoesNotStartRepeatingUnconfirmedExecs() throws IOException {
        var once = new TargetBatchApplier(connection, line -> fail("unexpected retry"), 0);
        when(batch.readControlState(lease)).thenReturn(state(PREVIOUS));
        doThrow(new EOFException()).when(batch).send(FENCE, lease);
        assertThrows(SyncBlockedException.class,
                () -> once.apply(batch, NEXT, FENCE, lease, PREVIOUS, (attempt, pending) -> assertTrue(pending)));
        verify(batch).send(FENCE, lease);
        verify(batch, never()).writeCursor(any(), any());
    }

    private TargetCheckpoint applyExpectingPendingWrite(boolean expected) throws IOException {
        return applier.apply(batch, NEXT, FENCE, lease, PREVIOUS, (attempt, pending) -> {
            assertTrue(attempt <= 10, "unexpected retry loop");
            assertEquals(expected, pending);
        });
    }

    private static ControlState state(TargetCheckpoint cursor) {
        return new ControlState(Optional.of(FENCE), Optional.ofNullable(cursor));
    }

    private static TargetCheckpoint position(long generation, String replicationId, long offset, int db) {
        return new TargetCheckpoint("epoch", generation, replicationId, offset, db, Instant.EPOCH);
    }
}
