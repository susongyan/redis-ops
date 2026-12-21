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
