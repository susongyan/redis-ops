package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan.PlannedCommand;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@Timeout(5)
class ClusterWriteWindowTest {
    private static final RedisEndpoint A = new RedisEndpoint("a", 6379);
    private static final RedisEndpoint B = new RedisEndpoint("b", 6379);
    private static final TargetFence FENCE = new TargetFence("epoch", 1, "runtime", "worker", Instant.EPOCH);
    private final ClusterTargetRouter router = mock(ClusterTargetRouter.class);
    private final ClusterWriteWindow.Sender sender = mock(ClusterWriteWindow.Sender.class);
    private final LeaseGuard lease = new LeaseGuard(Duration.ZERO);
    private final TargetBatchApplier applier = new TargetBatchApplier(router, event -> {
    }, (delay, guard) -> guard.assertValid());

    @BeforeEach
    void prepare() throws IOException {
        lease.grant(Duration.ofMinutes(1));
        when(router.targetForSlot(1)).thenReturn(A);
        when(router.targetForSlot(2)).thenReturn(B);
        when(router.readWindowState(lease)).thenReturn(state(0));
        when(sender.submitAll(anyList())).thenCallRealMethod();
        when(sender.submit(any(), anyInt(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
    }

    @Test
    void submitsTheNextInboxReadBeforeTheFirstReplyUnderOneWatch() throws Exception {
        var first = set(1, 10);
        var next = set(1, 20);
        var reply = new CompletableFuture<Void>();
        when(sender.submit(A, 1, List.of(first))).thenReturn(reply);
        when(sender.submit(A, 1, List.of(next))).thenAnswer(call -> {
            assertTrue(reply.complete(null));
            return CompletableFuture.completedFuture(null);
        });
        var window = window(List.of(first), 2, (room, stop) -> {
            assertEquals(1, room);
            assertFalse(stop.getAsBoolean());
            return List.of(next);
        });

        assertEquals(2, window.confirmed(apply(window, 0)));
        assertTrue(window.drained());
        var order = inOrder(router, sender);
        order.verify(router).readWindowState(lease);
        order.verify(sender).submit(A, 1, List.of(first));
        order.verify(sender).submit(A, 1, List.of(next));
        order.verify(router).writeWindowCursor(checkpoint(20), lease);
    }

    @Test
    void fullSourceReadCanFeedFastTargetsBehindAGapAndCompactTheirResults() throws Exception {
        var gap = new CompletableFuture<Void>();
        var slow = set(1, 10);
        when(sender.submit(A, 1, List.of(slow))).thenReturn(gap);
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var window = window(List.of(slow, set(2, 20)), 2, (room, stop) -> {
            assertEquals(1, room);
            int n = reads.incrementAndGet();
            if (n == 10) {
                gap.complete(null);
                return List.of();
            }
            return List.of(set(2, 20 + 10L * n));
        });
        var prefix = apply(window, 0);
        assertEquals(checkpoint(110), prefix);
        assertEquals(11, window.pendingCommands());
        assertEquals(11, window.confirmed(prefix));
        assertTrue(window.drained());
        verify(sender, times(10)).submit(eq(B), eq(2), anyList());
    }

    @Test
    void aCompletedNodeReleasesValuesWhileTheHeadIsStillWaitingAtABarrier() throws Exception {
        var fast = new CompletableFuture<Void>();
        var ref = new AtomicReference<ClusterWriteWindow>();
        var slow = new CompletableFuture<Void>() {
            @Override
            public Void get() {
                var entries = (java.util.Deque<?>) org.springframework.test.util.ReflectionTestUtils
                        .getField(ref.get(), "entries");
                assertEquals(2, entries.size());
                assertNull(org.springframework.test.util.ReflectionTestUtils.getField(entries.getLast(), "command"));
                assertFalse(isDone());
                complete(null);
                return null;
            }
        };
        when(sender.submit(eq(A), anyInt(), anyList())).thenReturn(slow);
        when(sender.submit(eq(B), anyInt(), anyList())).thenReturn(fast);
        var window = window(List.of(set(1, 10), set(2, 20), set(2, 30)), 3, (room, stop) -> {
            fast.complete(null);
            return List.of();
        });
        ref.set(window);
        assertEquals(3, window.confirmed(apply(window, 0)));
        verify(router).writeWindowCursor(checkpoint(30), lease);
    }

    @Test
    void aFullTargetOnlyStagesOneMoreInboxRead() throws Exception {
        var first = new CompletableFuture<Void>() {
            @Override
            public Void get() {
                complete(null);
                return null;
            }
        };
        var second = new CompletableFuture<Void>();
        when(sender.submit(eq(A), anyInt(), anyList())).thenReturn(first).thenReturn(second);
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var window = window(List.of(set(1, 10), set(1, 20)), 2, (room, stop) -> {
            assertEquals(1, reads.incrementAndGet());
            assertEquals(2, room);
            return List.of(set(1, 30), set(1, 40));
        });
        var prefix = apply(window, 0);
        assertEquals(checkpoint(20), prefix);
        assertEquals(2, window.confirmed(prefix));
        assertEquals(2, window.pendingCommands());
        second.complete(null);
        when(router.readWindowState(lease)).thenReturn(state(20));
        assertEquals(2, window.confirmed(apply(window, 20)));
    }

    @Test
    void aLostCursorReplyDoesNotResendTheOverlappedNextBatch() throws Exception {
        var next = set(2, 20);
        var feed = mock(ClusterWriteWindow.Feed.class);
        when(feed.poll(1)).thenReturn(List.of(next)).thenReturn(List.of());
        var window = window(List.of(set(1, 10)), 1, feed);
        when(router.readWindowState(lease)).thenReturn(state(0), state(0), state(10));
        doThrow(new EOFException()).doNothing().when(router).writeWindowCursor(checkpoint(10), lease);
        assertEquals(1, window.confirmed(apply(window, 0)));
        var order = inOrder(sender, router);
        order.verify(sender).submit(B, 2, List.of(next));
        order.verify(router, times(2)).writeWindowCursor(checkpoint(10), lease);
        assertEquals(1, window.confirmed(apply(window, 10)));
        verify(sender, times(1)).submit(B, 2, List.of(next));
        verify(router).writeWindowCursor(checkpoint(20), lease);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aLostExecReplyRecoversOnlyTheSubmittedPrefixEvenWhenTheGapCloses(boolean executed) throws Exception {
        var first = set(1, 10);
        var second = set(1, 20);
        var slow = set(2, 30);
        var last = set(1, 40);
        var gap = new CompletableFuture<Void>();
        when(sender.submit(B, 2, List.of(slow))).thenReturn(gap);
        when(router.readWindowState(lease)).thenReturn(state(0), state(executed ? 20 : 0), state(20));
        doAnswer(call -> {
            // This reply arrived too late to belong to the cursor transaction in flight.
            gap.complete(null);
            throw new EOFException();
        }).doNothing().when(router).writeWindowCursor(checkpoint(20), lease);
        var window = window(List.of(first, second, slow, last), 4, (room, stop) -> List.of());

        var prefix = apply(window, 0);
        assertEquals(checkpoint(20), prefix);
        verify(router).reopen();
        verify(router, times(executed ? 1 : 2)).writeWindowCursor(prefix, lease);
        verify(router, never()).writeWindowCursor(checkpoint(40), lease);
        assertEquals(2, window.confirmed(prefix));
        assertEquals(checkpoint(30), window.firstCheckpoint());
        assertEquals(2, window.confirmed(apply(window, 20)));
        assertTrue(window.drained());
        verify(router).writeWindowCursor(checkpoint(40), lease);
        verify(sender).submit(A, 1, List.of(first, second, last));
        verify(sender).submit(B, 2, List.of(slow));
        verify(sender, atLeastOnce()).submitAll(anyList());
        verifyNoMoreInteractions(sender);
    }

    @Test
    void movedReplaysTheFailedMasterAndItsLaterSameKeyWriteInOrderOnTheNewOwner() throws Exception {
        var first = set(1, 10);
        var unaffected = set(2, 20);
        var newer = set(1, 30);
        var failed = new CompletableFuture<Void>();
        var replacement = new RedisEndpoint("c", 6379);
        var owner = new AtomicReference<>(A);
        when(router.targetForSlot(1)).thenAnswer(call -> owner.get());
        doAnswer(call -> {
            owner.set(replacement);
            return null;
        }).when(router).refreshTopology();
        when(sender.submit(A, 1, List.of(first))).thenReturn(failed);
        when(sender.submit(A, 1, List.of(newer))).thenAnswer(call -> {
            failed.completeExceptionally(TargetCommandRejectedException.execTime(0, first,
                    new RespValue.Error("MOVED 1 c:6379")));
            return CompletableFuture.completedFuture(null);
        });
        var window = window(List.of(first, unaffected), 3, (room, stop) -> List.of(newer));

        assertEquals(3, window.confirmed(apply(window, 0)));
        verify(sender).submit(A, 1, List.of(first));
        verify(sender).submit(B, 2, List.of(unaffected));
        verify(sender).submit(A, 1, List.of(newer));
        verify(sender).submit(replacement, 1, List.of(first, newer));
        verify(sender, atLeastOnce()).submitAll(anyList());
        verifyNoMoreInteractions(sender);
        verify(router).writeWindowCursor(checkpoint(30), lease);
    }

    @Test
    void aSecondDisconnectBlocksAtTheGapWithoutResendingTheSuccessfulMaster() throws Exception {
        var first = set(1, 10);
        var later = set(2, 20);
        var disconnected = new CompletableFuture<Void>();
        when(sender.submit(A, 1, List.of(first))).thenReturn(disconnected);
        when(sender.submit(B, 2, List.of(later))).thenAnswer(call -> {
            disconnected.completeExceptionally(new EOFException());
            return CompletableFuture.completedFuture(null);
        });
        var window = window(List.of(first, later), 2, (room, stop) -> List.of());

        var blocked = assertThrows(SyncBlockedException.class, () -> apply(window, 0));
        assertEquals("BLOCKED_TARGET_UNREACHABLE", blocked.reason());
        assertEquals(checkpoint(10), window.firstCheckpoint());
        verify(sender, times(2)).submit(A, 1, List.of(first));
        verify(sender).submit(B, 2, List.of(later));
        verify(router, never()).writeWindowCursor(any(), any());
    }

    @Test
    void anUnsubmittedCursorAheadOfTheWindowBlocksBeforeAnySend() throws Exception {
        when(router.readWindowState(lease)).thenReturn(state(20));
        var window = window(List.of(set(1, 10)), 1, (room, stop) -> List.of());
        var blocked = assertThrows(SyncBlockedException.class, () -> apply(window, 0));
        assertEquals("BLOCKED_RESERVED_NAMESPACE", blocked.reason());
        verifyNoInteractions(sender);
        verify(router, never()).writeWindowCursor(any(), any());
        assertFalse(window.drained());
    }

    private ClusterWriteWindow window(List<PlannedCommand> initial, int size, ClusterWriteWindow.Feed feed) {
        return new ClusterWriteWindow(router, sender, () -> size, ClusterWriteWindowTest::checkpoint, feed, () -> {
        }, initial, new io.micrometer.core.instrument.simple.SimpleMeterRegistry().timer("cursor"));
    }

    private TargetCheckpoint apply(ClusterWriteWindow window, long previous) throws IOException {
        return applier.apply(window, window.firstCheckpoint(), FENCE, lease, checkpoint(previous), null);
    }

    private static PlannedCommand set(int slot, long offset) {
        return new PlannedCommand(slot, List.of("SET".getBytes(StandardCharsets.US_ASCII),
                ("key-" + slot).getBytes(StandardCharsets.US_ASCII),
                Long.toString(offset).getBytes(StandardCharsets.US_ASCII)), offset);
    }

    private static TargetCheckpoint checkpoint(long offset) {
        return new TargetCheckpoint("epoch", 1, "repl", offset, 0, Instant.EPOCH);
    }

    private static TargetCommandSession.ControlState state(long offset) {
        return new TargetCommandSession.ControlState(Optional.of(FENCE), Optional.of(checkpoint(offset)));
    }
}
