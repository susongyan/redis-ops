package io.github.susongyan.redisops.worker.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.sync.contract.SyncContractStatus;
import io.github.susongyan.redisops.worker.domain.WorkerSyncRuntime;
import io.github.susongyan.redisops.worker.domain.WorkerSyncTask;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncExecutionPort;
import io.github.susongyan.redisops.worker.protocol.CommandPlan.PlannedCommand;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.github.susongyan.redisops.worker.runtime.RedisDataEndpointResolver.ClusterMaster;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.util.ReflectionTestUtils.*;

class ClusterSyncTaskRunnerReadAheadTest {
    enum Boundary {
        MIXED, TRANSACTION, PACED, FAMILY_CHANGE, HASH, MEMBERS, ZSET, ABSOLUTE_SET, DELETE, GAP;

        boolean coalesces() {
            return switch (this) {
                case PACED, HASH, MEMBERS, ZSET, ABSOLUTE_SET, DELETE -> true;
                default -> false;
            };
        }

        ReplicationCommand write(int offset) {
            return switch (this) {
                case HASH -> command(offset, "HSET", "hash", "field", "value" + offset);
                case MEMBERS -> command(offset, offset == 1 ? "SADD" : "SREM", "k", "member");
                case ZSET -> command(offset, "ZADD", "k", Integer.toString(offset), "member");
                case ABSOLUTE_SET -> command(offset, "SET", "k", "v", "PXAT", "4102444800000");
                case DELETE -> command(offset, "DEL", "k" + offset);
                case FAMILY_CHANGE -> offset == 1
                        ? command(1, "SET", "k", "v")
                        : command(2, "HSET", "hash", "field", "value");
                default -> command(offset, "SET", "k", Integer.toString(offset));
            };
        }
    }

    @ParameterizedTest
    @EnumSource(Boundary.class)
    @Timeout(10)
    void adjacentReadsJoinOrWaitForTheCursorAccordingToTheirPlannedSemantics(Boundary boundary, @TempDir Path data)
            throws Exception {
        var source = profile(1);
        var target = profile(2);
        var endpoints = mock(RedisDataEndpointResolver.class);
        var node = new RedisEndpoint("target", 6379);
        when(endpoints.resolveClusterMasters(source)).thenReturn(List.of(
                new ClusterMaster(new RedisEndpoint("source", 6379), "source", 0, 16383)));
        when(endpoints.resolveClusterMasters(target)).thenReturn(List.of(new ClusterMaster(node, "target", 0, 16383)));
        when(endpoints.readServerVersion(any(), any())).thenReturn("7.0.10");
        var now = Instant.now();
        var task = new WorkerSyncTask(17L, "SYNC-17", null, 1, 2, "MIGRATION", "FULL_AND_INCREMENTAL",
                SyncContractStatus.INCR_SYNCING, "NATIVE_JAVA", 0, 0, "[\"*\"]", "[]", "{\"policyVersion\":\"v3\"}",
                "PRESERVE", 1, 100_000_000, 64L * 1024 * 1024, 1, 100, 3, "SPOOL", "START", true, "ticket",
                null, "epoch", null, null, 1, now, now, null);
        var meters = new SimpleMeterRegistry();
        try (var runner = new ClusterSyncTaskRunner(task, false, id -> id == 1 ? source : target,
                mock(WorkerSyncExecutionPort.class), mock(SyncRunnerStateReporter.class),
                new SpoolKeyProvider("", "NONE"), endpoints, new ObjectMapper(), data, 1024,
                Duration.ofSeconds(1), Duration.ofSeconds(10), 1, 1, 1, 3, 1024, 64 * 1024 * 1024L,
                Duration.ZERO, Duration.ofSeconds(1), new SplitKeySettings(0, 64 * 1024, 128, 0, false),
                meters)) {
            runner.prepare();
            runner.leaseAcquired(new WorkerSyncRuntime(17, "runtime", "worker", now.plusSeconds(60), 1,
                    "INCR_SYNCING", now, 0, 1L, now, 0, null, null, now, now));
            var clock = new AtomicLong();
            var channel = ((List<?>) getField(runner, "channels")).getFirst();
            var inbox = (IncrementalInbox) getField(channel, "inbox");
            var outage = (SpoolTargetRecovery) getField(channel, "outage");
            var fence = (TargetFence) getField(channel, "channelFence");
            outage.confirmed(new TargetCheckpoint("epoch", 1, "repl", 0, 0, now));
            setField(channel, "replicationId", "repl");
            ((AtomicLong) getField(channel, "applied")).set(0);
            ((AtomicLong) getField(channel, "received")).set(0);
            setField(channel, "live", true);
            var events = new ArrayList<String>();
            var router = mock(ClusterTargetRouter.class);
            setField(channel, "routedTarget", router);
            when(router.targetForSlot(anyInt())).thenReturn(node);
            when(router.applier()).thenReturn(new TargetBatchApplier(router, events::add));
            when(router.readWindowState(any())).thenAnswer(call -> new TargetCommandSession.ControlState(
                    Optional.of(fence), Optional.of(outage.previous())));
            doAnswer(call -> {
                events.add("cursor " + call.<TargetCheckpoint>getArgument(0).appliedOffset());
                if (boundary == Boundary.GAP)
                    ((java.util.concurrent.atomic.AtomicBoolean) getField(channel, "stopped")).set(true);
                setField(runner, "finishing", true);
                return null;
            }).when(router).writeWindowCursor(any(), any());
            when(router.apply(anyList(), any(), any(), any(), any(), any())).thenAnswer(call -> {
                assertEquals(outage.previous(), call.getArgument(4));
                var commands = call.<List<PlannedCommand>>getArgument(0);
                var checkpoint = call.<TargetCheckpoint>getArgument(1);
                events.add("ordinary " + commands.stream().map(PlannedCommand::commandName).toList()
                        + " through " + checkpoint.appliedOffset());
                return checkpoint;
            });

            var sender = mock(ClusterTargetChannels.class, withSettings().mockMaker("mock-maker-inline"));
            when(sender.submitAll(anyList()))
                    .thenAnswer(call -> call.<List<ClusterWriteWindow.Submission>>getArgument(0)
                            .stream().map(g -> sender.submit(g.endpoint(), g.slot(), g.commands())).toList());
            setField(runner, "targetChannels", sender);
            var firstReply = new CompletableFuture<Void>() {
                @Override
                public Void get() {
                    if (boundary.coalesces()) {
                        assertTrue(isDone());
                        assertNull(getField(channel, "readAhead"));
                        return null;
                    }
                    // The ordinary path must retain the read even when the target is now ready.
                    if (boundary == Boundary.GAP) {
                        assertEquals(true, getField(channel, "disconnecting"));
                        assertNull(getField(channel, "readAhead"));
                    } else {
                        assertNotNull(getField(channel, "readAhead"));
                        assertEquals(boundary != Boundary.TRANSACTION, inbox.drained());
                    }
                    assertEquals(0, clock.get());
                    assertFalse(isDone());
                    complete(null);
                    return null;
                }
            };
            setField(runner, "applyPacer", new ApplyPacer(clock::get, nanos -> {
                fail("source must not pace a cluster write");
            }));
            when(sender.submit(eq(node), anyInt(), anyList())).thenAnswer(call -> {
                var commands = call.<List<PlannedCommand>>getArgument(2);
                assertEquals(1, commands.size());
                long offset = commands.getFirst().sourceEndOffset();
                events.add("shared " + offset);
                if (offset != 1) {
                    if (boundary.coalesces())
                        assertTrue(firstReply.complete(null));
                    return CompletableFuture.completedFuture(null);
                }
                // Publish only after the first SET has left the inbox. The window has two slots left.
                if (boundary == Boundary.GAP) {
                    inbox.publish(boundary.write(3));
                } else if (boundary == Boundary.TRANSACTION) {
                    inbox.publish(command(2, "MULTI"));
                    inbox.publish(command(3, "SET", "k", "2"));
                    inbox.publish(command(4, "EXEC"));
                } else {
                    inbox.publish(boundary.write(2));
                    if (boundary == Boundary.MIXED)
                        inbox.publish(command(3, "INCR", "k"));
                }
                return firstReply;
            });
            inbox.publish(boundary.write(1));
            invokeMethod(channel, "applyLive");

            assertEquals(switch (boundary) {
                case GAP -> List.of("shared 1", "cursor 1");
                case MIXED -> List.of("shared 1", "cursor 1", "ordinary [SET, INCR] through 3");
                case TRANSACTION -> List.of("shared 1", "cursor 1", "ordinary [SET] through 4");
                case FAMILY_CHANGE -> List.of("shared 1", "cursor 1", "shared 2", "cursor 2");
                case PACED, HASH, MEMBERS, ZSET, ABSOLUTE_SET, DELETE -> List.of("shared 1", "shared 2", "cursor 2");
            }, events);
            assertEquals(0, clock.get());
            assertEquals(getField(channel, "persisted"), outage.previous().appliedOffset());
            assertNull(getField(channel, "readAhead"));
            assertEquals(boundary != Boundary.GAP, inbox.drained());
        } finally {
            meters.close();
        }
    }

    private static WorkerRedisConnectionProfile profile(long id) {
        return new WorkerRedisConnectionProfile(id, WorkerClusterMode.CLUSTER,
                List.of("seed:6379"), null, null, "NONE", null);
    }

    private static ReplicationCommand command(long offset, String... words) {
        return new ReplicationCommand(words[0], Arrays.stream(words)
                .map(word -> word.getBytes(StandardCharsets.US_ASCII)).toList(), offset, offset);
    }
}
