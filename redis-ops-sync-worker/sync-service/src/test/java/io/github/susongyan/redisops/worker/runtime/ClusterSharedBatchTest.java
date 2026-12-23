package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.CommandPlan.PlannedCommand;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.EOFException;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Exercise the ordinary batch and its real recovery logic with only the two wire paths stubbed. */
@Timeout(5)
class ClusterSharedBatchTest {
    private static final RedisEndpoint A = new RedisEndpoint("a", 6379);
    private static final RedisEndpoint B = new RedisEndpoint("b", 6379);
    private static final RedisEndpoint C = new RedisEndpoint("c", 6379);
    private static final TargetFence FENCE = new TargetFence("epoch", 1, "runtime", "worker", Instant.EPOCH);
    private static final TargetCheckpoint NEXT = checkpoint(40);
    private final WorkerRedisConnectionProfile profile = new WorkerRedisConnectionProfile(1, WorkerClusterMode.CLUSTER,
            List.of(A.address()), null, null, "NONE", null);
    private final RedisDataEndpointResolver resolver = mock(RedisDataEndpointResolver.class);
    private final ClusterWriteWindow.Sender sender = mock(ClusterWriteWindow.Sender.class);
    private final LeaseGuard lease = new LeaseGuard(Duration.ZERO);
    private final List<String> events = new ArrayList<>();
    private final ClusterTargetRouter router = spy(new ClusterTargetRouter(profile, resolver, 1, "source",
            Duration.ofSeconds(1), Duration.ofSeconds(1), events::add, masters(B), sender));

    @BeforeEach
    void prepare() throws IOException {
        lease.grant(Duration.ofMinutes(1));
        doReturn(new TargetBatchApplier(router, events::add, (delay, guard) -> guard.assertValid()))
                .when(router).applier();
        doReturn(state(0)).when(router).readWindowState(lease);
        doNothing().when(router).writeWindowCursor(any(), any());
        when(resolver.resolveClusterMasters(profile)).thenReturn(masters(B));
        when(sender.submitAll(anyList())).thenCallRealMethod();
        when(sender.submit(any(), anyInt(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
    }

    @AfterEach
    void close() {
        router.close();
        profile.close();
    }

    @Test
    void mixedBatchSubmitsAllMastersBeforeWaitingAndKeepsBroadcastInPlace() throws Exception {
        var count = command(1, 10, "INCR", "counter");
        var hash = command(9000, 20, "HSET", "hash", "field", "value");
        var load = command(CommandPlan.ALL_MASTERS_SLOT, 30, "FUNCTION", "LOAD", "REPLACE", "library");
        var tail = command(2, 40, "RPUSH", "list", "entry");
        var firstReply = new CompletableFuture<Void>();
        when(sender.submit(A, 0, List.of(count, load, tail))).thenReturn(firstReply);
        when(sender.submit(B, 8192, List.of(hash, load))).thenAnswer(call -> {
            verify(router, never()).writeWindowCursor(any(), any());
            assertTrue(firstReply.complete(null));
            return CompletableFuture.completedFuture(null);
        });

        assertEquals(NEXT, router.apply(List.of(count, hash, load, tail), NEXT, FENCE, lease));

        var order = inOrder(router, sender);
        order.verify(router).readWindowState(lease);
        order.verify(sender).submit(A, 0, List.of(count, load, tail));
        order.verify(sender).submit(B, 8192, List.of(hash, load));
        order.verify(router).writeWindowCursor(NEXT, lease);
        verify(sender, atLeastOnce()).submitAll(anyList());
        verifyNoMoreInteractions(sender);
    }

    @Test
    void movedReroutesOnlyTheRefusedGroupAndPreservesItsOriginalIndex() throws Exception {
        var count = command(1, 10, "INCR", "counter");
        var push = command(9000, 40, "RPUSH", "list", "entry");
        var moved = TargetCommandRejectedException.execTime(0, push, new RespValue.Error("MOVED 9000 c:6379"));
        when(sender.submit(B, 8192, List.of(push))).thenReturn(CompletableFuture.failedFuture(moved));
        when(resolver.resolveClusterMasters(profile)).thenReturn(masters(C));

        assertEquals(NEXT, router.apply(List.of(count, push), NEXT, FENCE, lease, checkpoint(0), null));

        verify(sender).submit(A, 0, List.of(count));
        verify(sender).submit(B, 8192, List.of(push));
        verify(sender).submit(C, 8192, List.of(push));
        verify(router).writeWindowCursor(NEXT, lease);
        assertTrue(events.stream().anyMatch(line -> line.contains("error=MOVED")
                && line.contains("index=1") && line.contains("node=b:6379")));
        assertEquals(1, resends());
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(longs = {9, 40, 41})
    void movedCannotAdoptAnUnsubmittedOrMissingCursor(Long offset) throws Exception {
        var count = command(9000, 40, "INCR", "counter");
        var moved = TargetCommandRejectedException.execTime(0, count, new RespValue.Error("MOVED 9000 c:6379"));
        when(sender.submit(B, 8192, List.of(count))).thenReturn(CompletableFuture.failedFuture(moved));
        when(resolver.resolveClusterMasters(profile)).thenReturn(masters(C));
        var changed = new TargetCommandSession.ControlState(Optional.of(FENCE),
                Optional.ofNullable(offset).map(ClusterSharedBatchTest::checkpoint));
        doReturn(state(10), changed).when(router).readWindowState(lease);

        var blocked = assertThrows(SyncBlockedException.class,
                () -> router.apply(List.of(count), NEXT, FENCE, lease, checkpoint(10), null));

        assertEquals("BLOCKED_RESERVED_NAMESPACE", blocked.reason());
        verify(sender).submit(B, 8192, List.of(count));
        verify(sender, atLeastOnce()).submitAll(anyList());
        verifyNoMoreInteractions(sender);
        verify(router, never()).writeWindowCursor(any(), any());
        assertEquals(0, resends());
    }

    @Test
    void onlyAReaderWithoutAPreviousPositionMayAdoptAnExistingCursor() throws Exception {
        var count = command(1, 40, "INCR", "counter");
        doReturn(state(40)).when(router).readWindowState(lease);

        assertThrows(SyncBlockedException.class,
                () -> router.apply(List.of(count), NEXT, FENCE, lease, checkpoint(10), null));
        assertEquals(NEXT, router.apply(List.of(count), NEXT, FENCE, lease));

        verifyNoInteractions(sender);
        verify(router, never()).writeWindowCursor(any(), any());
    }

    @Test
    void aTransientRefusalBesideAnAppliedIncrementOnTheSameMasterCannotReplayTheGroup() throws Exception {
        var count = command(1, 10, "INCR", "counter");
        var hash = command(2, 40, "HSET", "hash", "field", "value");
        var mixed = List.of(count, hash);
        var moved = TargetCommandRejectedException.execTime(1, hash, new RespValue.Error("MOVED 2 c:6379"));
        when(sender.submit(A, 0, mixed)).thenReturn(CompletableFuture.failedFuture(moved));

        var blocked = assertThrows(SyncBlockedException.class, () -> router.apply(mixed, NEXT, FENCE, lease));

        assertEquals("BLOCKED_TARGET_COMMAND_REJECTED", blocked.reason());
        verify(sender).submit(A, 0, mixed);
        verify(router, never()).writeWindowCursor(any(), any());
        assertEquals(0, resends());
    }

    @Test
    void aLostReplyAfterWritingAnIncrementCannotBeTreatedAsANeverSentGroup() throws Exception {
        var count = command(1, 40, "INCR", "counter");
        when(sender.submit(A, 0, List.of(count))).thenReturn(CompletableFuture.failedFuture(new EOFException()));

        var blocked = assertThrows(SyncBlockedException.class,
                () -> router.apply(List.of(count), NEXT, FENCE, lease));

        assertEquals("BLOCKED_TARGET_UNREACHABLE", blocked.reason());
        verify(sender).submit(A, 0, List.of(count));
        verify(router, never()).writeWindowCursor(any(), any());
        assertEquals(0, resends());
    }

    @Test
    void aLostSetReplyCanRetryTheAffectedNodeWithoutRepeatingAnIncrementElsewhere() throws Exception {
        var count = command(1, 10, "INCR", "counter");
        var set = command(9000, 40, "SET", "key", "new");
        when(sender.submit(B, 8192, List.of(set))).thenReturn(CompletableFuture.failedFuture(new EOFException()))
                .thenReturn(CompletableFuture.completedFuture(null));

        assertEquals(NEXT, router.apply(List.of(count, set), NEXT, FENCE, lease));

        verify(sender).submit(A, 0, List.of(count));
        verify(sender, times(2)).submit(B, 8192, List.of(set));
        verify(router).writeWindowCursor(NEXT, lease);
        assertEquals(1, resends());
    }

    @Test
    void permanentRefusalOutranksAnotherNodesDisconnectAndNeverPublishesTheCursor() throws Exception {
        var count = command(1, 10, "INCR", "counter");
        var push = command(9000, 20, "RPUSH", "list", "entry");
        var hash = command(9001, 40, "HSET", "hash", "field", "secret-value");
        var rejected = TargetCommandRejectedException.execTime(1, hash, new RespValue.Error("WRONGTYPE detail"));
        when(sender.submit(A, 0, List.of(count))).thenReturn(CompletableFuture.failedFuture(new EOFException()));
        when(sender.submit(B, 8192, List.of(push, hash))).thenReturn(CompletableFuture.failedFuture(rejected));

        var blocked = assertThrows(SyncBlockedException.class,
                () -> router.apply(List.of(count, push, hash), NEXT, FENCE, lease));

        assertEquals("BLOCKED_TARGET_COMMAND_REJECTED", blocked.reason());
        assertTrue(events.stream().anyMatch(line -> line.contains("error=WRONGTYPE")
                && line.contains("index=2") && line.contains("node=b:6379")));
        assertFalse(events.toString().contains("secret-value"));
        assertEquals(0, resends());
        verify(router, never()).writeWindowCursor(any(), any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void neverSentGroupKeepsTheBroadcastConfirmationAndSpendsAtMostOneResend(boolean recovered) throws Exception {
        var count = command(1, 10, "INCR", "counter");
        var load = command(CommandPlan.ALL_MASTERS_SLOT, 20, "FUNCTION", "LOAD", "REPLACE", "library");
        var push = command(9000, 40, "RPUSH", "list", "entry");
        var pending = List.of(load, push);
        var lost = CompletableFuture.<Void>failedFuture(new ClusterTargetChannels.NotSentException(new EOFException()));
        when(sender.submit(B, 8192, pending)).thenReturn(lost)
                .thenReturn(recovered ? CompletableFuture.completedFuture(null) : lost);
        var waits = new ArrayList<Boolean>();
        var commands = List.of(count, load, push);
        TargetBatchApplier.OutageWait outage = (attempt, uncertain) -> waits.add(uncertain);

        if (recovered) {
            assertEquals(NEXT, router.apply(commands, NEXT, FENCE, lease, checkpoint(0), outage));
            verify(router).writeWindowCursor(NEXT, lease);
        } else {
            var blocked = assertThrows(SyncBlockedException.class,
                    () -> router.apply(commands, NEXT, FENCE, lease, checkpoint(0), outage));
            assertEquals("BLOCKED_TARGET_UNREACHABLE", blocked.reason());
            verify(router, never()).writeWindowCursor(any(), any());
        }
        assertFalse(waits.isEmpty());
        assertTrue(waits.stream().allMatch(Boolean::booleanValue));
        verify(sender).submit(A, 0, List.of(count, load));
        verify(sender, times(2)).submit(B, 8192, pending);
        assertEquals(1, resends());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void missingCursorReplyNeverRepeatsAConfirmedIncrement(boolean committed) throws Exception {
        var count = command(1, 40, "INCR", "counter");
        doReturn(state(0), state(committed ? 40 : 0)).when(router).readWindowState(lease);
        doThrow(new EOFException()).doNothing().when(router).writeWindowCursor(NEXT, lease);

        assertEquals(NEXT, router.apply(List.of(count), NEXT, FENCE, lease, checkpoint(0),
                (attempt, pending) -> assertTrue(pending)));

        verify(sender).submit(A, 0, List.of(count));
        verify(router, times(committed ? 1 : 2)).writeWindowCursor(NEXT, lease);
        assertEquals(0, resends());
    }

    @Test
    void aNewFencePreventsRetryingEvenANeverSentIncrement() throws Exception {
        var count = command(1, 40, "INCR", "counter");
        var successor = new TargetFence("epoch", 2, "replacement", "worker", Instant.EPOCH);
        var takenOver = new TargetCommandSession.ControlState(Optional.of(successor), Optional.of(checkpoint(0)));
        doReturn(state(0), takenOver).when(router).readWindowState(lease);
        when(sender.submit(A, 0, List.of(count))).thenReturn(
                CompletableFuture.failedFuture(new ClusterTargetChannels.NotSentException(new EOFException())));

        assertThrows(TargetCommandSession.FencingException.class,
                () -> router.apply(List.of(count), NEXT, FENCE, lease));

        verify(sender).submit(A, 0, List.of(count));
        verify(router, never()).writeWindowCursor(any(), any());
        assertEquals(0, resends());
    }

    private long resends() {
        return events.stream().filter(line -> line.startsWith("TARGET_BATCH_RESENT ")).count();
    }

    private static List<RedisDataEndpointResolver.ClusterMaster> masters(RedisEndpoint second) {
        return List.of(new RedisDataEndpointResolver.ClusterMaster(A, "first", 0, 8191),
                new RedisDataEndpointResolver.ClusterMaster(second, "second", 8192, 16383));
    }

    private static PlannedCommand command(int slot, long offset, String... args) {
        return new PlannedCommand(slot, Arrays.stream(args).map(arg -> arg.getBytes(US_ASCII)).toList(), offset);
    }

    private static TargetCheckpoint checkpoint(long offset) {
        return new TargetCheckpoint("epoch", 1, "repl", offset, 0, Instant.EPOCH);
    }

    private static TargetCommandSession.ControlState state(long offset) {
        return new TargetCommandSession.ControlState(Optional.of(FENCE), Optional.of(checkpoint(offset)));
    }
}
