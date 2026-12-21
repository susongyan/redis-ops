package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncCommandPolicy;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class StandaloneTransactionExecutionTest {
    @Test
    void transactionCrossesSeveralHundredCommandBatchesWithoutIntermediateWrites() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.apply(command(1, "MULTI"));
            for (int batch = 0; batch < 3; batch++) {
                ReplicationCommand[] commands = new ReplicationCommand[100];
                for (int i = 0; i < 100; i++)
                    commands[i] = command(2L + batch * 100 + i, "INCR", "biz:a");
                fixture.apply(commands);
                verifyNoInteractions(fixture.target);
            }
            fixture.apply(command(302, "EXEC"));
            verify(fixture.target).applyMulti(argThat(commands -> commands.size() == 300), any(), any());
            verify(fixture.target).writeCursor(argThat(checkpoint -> checkpoint.appliedOffset() == 302), any());
        }
    }

    @Test
    void targetIsNotCalledUntilExecAndCheckpointUsesWholeUnitBoundary() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.apply(command(1, "MULTI"), command(2, "INCR", "biz:a"));
            verifyNoInteractions(fixture.target);
            fixture.apply(command(3, "INCR", "biz:b"), command(4, "EXEC"));
            var checkpoint = ArgumentCaptor.forClass(TargetCheckpoint.class);
            verify(fixture.target).readControlState(any());
            verify(fixture.target).applyMulti(argThat(commands -> commands.size() == 2), any(), any());
            verify(fixture.target).writeCursor(checkpoint.capture(), any());
            assertEquals(4, checkpoint.getValue().appliedOffset());
            fixture.apply(command(1, "MULTI"), command(2, "INCR", "biz:a"), command(3, "INCR", "biz:b"),
                    command(4, "EXEC"));
            verifyNoMoreInteractions(fixture.target);
        }
    }
    @Test
    void mixedScopeTransactionNeverReachesTarget() throws Exception {
        try (var fixture = new Fixture()) {
            var blocked = assertThrows(SyncBlockedException.class, () -> fixture.apply(command(1, "MULTI"),
                    command(2, "INCR", "biz:a"), command(3, "INCR", "outside"), command(4, "EXEC")));
            assertEquals("BLOCKED_TRANSACTION_MIXED_SCOPE", blocked.reason());
            verifyNoInteractions(fixture.target);
        }
    }
    @Test
    void terminalIncompleteTransactionFailsClosed() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.apply(command(1, "MULTI"), command(2, "INCR", "biz:a"));
            var blocked = assertThrows(SyncBlockedException.class,
                    () -> ReflectionTestUtils.invokeMethod(fixture.runner, "assertCompleteTransactionInput"));
            assertEquals("BLOCKED_TRANSACTION_INCOMPLETE", blocked.reason());
            verifyNoInteractions(fixture.target);
        }
    }
    /**
     * ADR-040 §3: the task row's incremental batch size is the number of ordinary commands in one
     * target transaction. A spool batch cut by its byte cap can be larger than the count, so the
     * batcher cuts to the same size instead of its own default.
     */
    @Test
    void ordinaryCommandsAreCutToTheConfiguredIncrementalBatchSize() throws Exception {
        try (var fixture = new Fixture()) {
            when(fixture.task.incrementalApplyPipelineSize()).thenReturn(40);
            fixture.apply(ordinaryCommands(250));
            verify(fixture.target, times(6)).applyMulti(argThat(commands -> commands.size() == 40), any(), any());
            verify(fixture.target).applyMulti(argThat(commands -> commands.size() == 10), any(), any());
            verify(fixture.target, times(7)).writeCursor(any(), any());
        }
    }
    @Test
    void workerDefaultCutsOrdinaryCommandsWhenTheTaskRowNamesNoSize() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.apply(ordinaryCommands(250));
            verify(fixture.target, times(2)).applyMulti(argThat(commands -> commands.size() == 100), any(), any());
            verify(fixture.target).applyMulti(argThat(commands -> commands.size() == 50), any(), any());
            verify(fixture.target, times(3)).writeCursor(any(), any());
        }
    }

    @Test
    void ordinaryBatchSubBatchesByExpandedCountAndBytesWhilePreservingSelectDatabase() throws Exception {
        try (var fixture = new Fixture()) {
            var filter = new KeyFilter(List.of("biz:*"), List.of());
            var splitPolicy = new SyncCommandPolicy(true, true, Set.of(), "v3");
            ReflectionTestUtils.setField(fixture.runner, "planner", new CommandPlanner(filter, false, splitPolicy));
            fixture.runner.configureReplicationLimits(new ReplicationLimits(128 * 1024 * 1024, 1_048_576, 100_000,
                    128L * 1024 * 1024, 1024L));
            when(fixture.task.incrementalApplyPipelineSize()).thenReturn(100);

            String medium = "m".repeat(450);
            String huge = "h".repeat(2000);
            fixture.apply(
                    command(1, "SET", "biz:a", medium),
                    command(2, "SET", "biz:b", medium),
                    command(3, "SELECT", "1"),
                    command(4, "SET", "biz:db1", medium),
                    command(5, "SELECT", "0"),
                    command(6, "SET", "biz:c", medium),
                    command(7, "SET", "biz:big", huge),
                    command(8, "SELECT", "2"),
                    command(9, "SET", "biz:db2", "ignored"));
            // DB 2 stays active across calls until another SELECT switches back to sourceDb (0).
            fixture.apply(command(10, "SET", "biz:still-db2", "ignored"));

            // Switch back to DB 0 and exercise expanded-count sub-batching (1025-key DEL -> 3 SAFE_SPLIT chunks >
            // maxCommands=2).
            fixture.runner.configureReplicationLimits(new ReplicationLimits(128 * 1024 * 1024, 1_048_576, 100_000,
                    128L * 1024 * 1024, 64L * 1024 * 1024));
            when(fixture.task.incrementalApplyPipelineSize()).thenReturn(2);
            List<byte[]> delArgs = new ArrayList<>(1026);
            delArgs.add("DEL".getBytes(StandardCharsets.UTF_8));
            for (int i = 0; i < 1025; i++)
                delArgs.add(("biz:d" + i).getBytes(StandardCharsets.UTF_8));
            fixture.apply(
                    command(11, "SELECT", "0"),
                    command(12, "SET", "biz:pre", "1"),
                    new ReplicationCommand("DEL", delArgs, 13, 13),
                    command(14, "SET", "biz:post", "2"));

            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<CommandPlan.PlannedCommand>> batches = ArgumentCaptor.forClass(List.class);
            var checkpoints = ArgumentCaptor.forClass(TargetCheckpoint.class);
            verify(fixture.target, times(6)).applyMulti(batches.capture(), any(), any());
            verify(fixture.target, times(6)).writeCursor(checkpoints.capture(), any());

            assertEquals(List.of(2, 1, 1, 1, 3, 1),
                    batches.getAllValues().stream().map(List::size).toList());
            assertEquals(List.of(5L, 6L, 7L, 12L, 13L, 14L),
                    checkpoints.getAllValues().stream().map(TargetCheckpoint::appliedOffset).toList());
            assertTrue(checkpoints.getAllValues().stream().allMatch(c -> c.sourceDatabase() == 0));
        }
    }

    @Test
    void transactionLimitAssemblyExceptionMapsToBlockedReasonWithSafeDetail() throws Exception {
        try (var fixture = new Fixture()) {
            ReflectionTestUtils.setField(fixture.runner, "transactionBatcher", new SourceExecutionBatcher(10, 120));
            var blocked = assertThrows(SyncBlockedException.class, () -> fixture.apply(
                    command(1, "MULTI"),
                    command(2, "SET", "biz:secret-key", "secret-val-" + "x".repeat(120)),
                    command(3, "EXEC")));
            assertEquals("BLOCKED_TRANSACTION_LIMIT", blocked.reason());
            assertTrue(blocked.getMessage().contains("command=SET"), blocked.getMessage());
            assertTrue(blocked.getMessage().contains("transactionMaxBytes=120"), blocked.getMessage());
            assertTrue(blocked.getMessage().contains("offset=2"), blocked.getMessage());
            assertFalse(blocked.getMessage().contains("secret-key"), blocked.getMessage());
            assertFalse(blocked.getMessage().contains("secret-val"), blocked.getMessage());
            verifyNoInteractions(fixture.target);
        }
    }
    private ReplicationCommand[] ordinaryCommands(int count) {
        ReplicationCommand[] commands = new ReplicationCommand[count];
        for (int i = 0; i < count; i++)
            commands[i] = command(i + 1, "INCR", "biz:a");
        return commands;
    }
    private ReplicationCommand command(long offset, String... args) {
        return new ReplicationCommand(args[0],
                Arrays.stream(args).map(s -> s.getBytes(StandardCharsets.UTF_8)).toList(), offset, offset);
    }
    private static final class Fixture implements AutoCloseable {
        final TargetCommandSession target = mock(TargetCommandSession.class,
                withSettings().mockMaker("mock-maker-inline"));
        final WorkerSyncTask task = mock(WorkerSyncTask.class, withSettings().mockMaker("mock-maker-inline"));
        final StandaloneSyncTaskRunner runner;
        Fixture() throws Exception {
            when(task.id()).thenReturn(17L);
            when(task.fullSyncEpoch()).thenReturn("test-epoch");
            var sync = mock(WorkerSyncExecutionPort.class);
            runner = new StandaloneSyncTaskRunner(task, false, null, sync, mock(SyncRunnerStateReporter.class), null,
                    null, new ObjectMapper(), Path.of("unused"), 1024, Duration.ofSeconds(1), Duration.ofSeconds(10), 1,
                    1, 1, 100,
                    1024,
                    64 * 1024 * 1024L, Duration.ZERO, Duration.ofSeconds(1),
                    new SplitKeySettings(0, 64 * 1024, 128, 0, false),
                    new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
            var filter = new KeyFilter(List.of("biz:*"), List.of());
            var policy = new SyncCommandPolicy(false, true, Set.of(), "v3");
            ReflectionTestUtils.setField(runner, "planner", new CommandPlanner(filter, false, policy));
            ReflectionTestUtils.setField(runner, "transactionBatcher", new SourceExecutionBatcher());
            ReflectionTestUtils.setField(runner, "transactionPlanner",
                    new SourceTransactionPlanner(filter, false, policy, 0));
            ReflectionTestUtils.setField(runner, "target", target);
            ReflectionTestUtils.setField(runner, "sourceEndpoint", new RedisEndpoint("127.0.0.1", 6379));
            var spool = mock(EncryptedSpool.class, withSettings().mockMaker("mock-maker-inline"));
            ReflectionTestUtils.setField(runner, "spool", spool);
            // What prepareSpool() puts over the spool: applyBatch asks the inbox whether anything waits.
            ReflectionTestUtils.setField(runner, "inbox",
                    new IncrementalInbox(spool, new java.util.concurrent.atomic.AtomicLong(), () -> 0, count -> {
                    }, count -> {
                    }, line -> {
                    }));
            // The target always reports an empty cursor owned by the runner's fence: every unit is sent.
            var fence = new TargetFence("test-epoch", 1, "runtime", "worker", Instant.now());
            ReflectionTestUtils.setField(runner, "targetFence", fence);
            when(target.readControlState(any())).thenAnswer(
                    call -> new TargetCommandSession.ControlState(Optional.of(fence), Optional.empty()));
        }
        void apply(ReplicationCommand... commands) {
            ReflectionTestUtils.invokeMethod(runner, "applyBatch", List.of(commands));
        }
        public void close() {
            runner.close();
        }
    }
}
