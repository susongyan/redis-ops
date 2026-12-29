package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.sync.contract.SyncCommandPolicy;
import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.KeyFilter;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import io.github.susongyan.redisops.worker.protocol.SourceTransactionAssembler;
import io.github.susongyan.redisops.worker.protocol.SourceTransactionPlanner;
import java.io.BufferedInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ClusterTargetChannelsTest {
    private final io.micrometer.core.instrument.simple.SimpleMeterRegistry meters = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
    private final LeaseGuard lease = new LeaseGuard(Duration.ZERO);

    @Test
    void sourcesShareOneMasterRateButNeverAnotherMastersWait() throws Exception {
        try (var slow = listen(); var fast = listen(); var channels = channels(() -> 2)) {
            channels.limitsUpdated(0, 1);
            var first = channels.submit(endpoint(slow), 1, List.of(set("a", 1)));
            try (var peer = accept(slow)) {
                var input = input(peer);
                expect(input, "a", 1);
                reply(peer, "+OK\r\n");
                first.get(5, TimeUnit.SECONDS);
                var queued = channels.submit(endpoint(slow), 2, List.of(set("b", 2)));
                var beforeAdmission = CompletableFuture
                        .supplyAsync(() -> channels.submit(endpoint(slow), 3, List.of(set("c", 3), set("d", 4))));
                var other = channels.submit(endpoint(fast), 4, List.of(set("x", 1)));
                try (var second = accept(fast)) {
                    expect(input(second), "x", 1);
                    reply(second, "+OK\r\n");
                    other.get(5, TimeUnit.SECONDS);
                }
                assertNoCommand(peer, input);
                assertFalse(beforeAdmission.isDone());
                channels.limitsUpdated(0, 0);
                expect(input, "b", 2);
                expect(input, "c", 3);
                assertNoCommand(peer, input);
                reply(peer, "+OK\r\n");
                expect(input, "d", 4);
                reply(peer, "+OK\r\n+OK\r\n");
                queued.get(5, TimeUnit.SECONDS);
                beforeAdmission.get(5, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
                assertTrue(meters.get("sync_apply_pacer_wait").timer().count() > 0);
            }
        }
    }

    @Test
    void idlePeerCloseIsDetectedBeforeAnotherNonRepeatableWrite() throws Exception {
        try (var server = listen(); var channels = channels(() -> 10)) {
            var endpoint = endpoint(server);
            var first = channels.submit(endpoint, 1, List.of(command(1, "INCR", "counter")));
            try (var peer = accept(server)) {
                expectCommand(input(peer), "INCR", "counter");
                reply(peer, ":1\r\n");
                first.get(5, TimeUnit.SECONDS);
                peer.shutdownOutput();
                // EOF proves the worker retired the socket without another request or PING.
                assertEquals(-1, peer.getInputStream().read());
            }
            var next = channels.submit(endpoint, 1, List.of(command(1, "INCR", "counter")));
            try (var peer = accept(server)) {
                expectCommand(input(peer), "INCR", "counter");
                reply(peer, ":2\r\n");
                next.get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void sendsLaterGroupsOnTheSameSocketBeforeRepliesAndLeavesOtherMastersIndependent() throws Exception {
        try (var slow = listen(); var fast = listen(); var channels = channels(() -> 10)) {
            var first = channels.submit(endpoint(slow), 1, List.of(set("shared", 1)));
            try (var peer = accept(slow)) {
                var input = input(peer);
                expect(input, "shared", 1);
                var second = channels.submit(endpoint(slow), 2, List.of(set("shared", 2), set("other", 3)));
                expect(input, "shared", 2);
                expect(input, "other", 3);
                var third = channels.submit(endpoint(fast), 3, List.of(set("third", 4)));
                try (var other = accept(fast)) {
                    expect(input(other), "third", 4);
                    reply(other, "+OK\r\n");
                    third.get(5, TimeUnit.SECONDS);
                }
                assertFalse(first.isDone());
                assertFalse(second.isDone());
                reply(peer, "+OK\r\n");
                first.get(5, TimeUnit.SECONDS);
                assertFalse(second.isDone());
                reply(peer, "+OK\r\n+OK\r\n");
                second.get(5, TimeUnit.SECONDS);
                var flushed = meters.get("sync_cluster_target_flush_commands").summary();
                assertEquals(3, flushed.count());
                assertEquals(4, flushed.totalAmount());
                assertTrue(meters.get("sync_cluster_target_flush_bytes").summary().totalAmount() > 0);
                assertEquals(3, meters.get("sync_cluster_target_group_time").timer().count());
                assertEquals(3, meters.get("sync_cluster_target_queue_time").timer().count());
                assertEquals(3, meters.get("sync_cluster_target_send_time").timer().count());
                assertEquals(3, meters.get("sync_cluster_target_reply_time").timer().count());
            }
        }
    }

    @Test
    void coalescesOnlyQueuedGroupsThatFitAndIsolatesTheRejectedGroup() throws Exception {
        try (var server = listen(); var channels = channels(() -> 4)) {
            var endpoint = endpoint(server);
            var first = channels.submit(endpoint, 1, List.of(set("a", 1)));
            var rejected = channels.submit(endpoint, 1,
                    List.of(set("b", 2), command(1, "HSET", "c", "f", "3"), set("d", 4)));
            var later = async(channels, endpoint, 2, List.of(command(2, "INCR", "counter")));
            try (var peer = accept(server)) {
                var input = input(peer);
                expect(input, "a", 1);
                expect(input, "b", 2);
                expectCommand(input, "HSET", "c", "f", "3");
                expect(input, "d", 4);
                assertNoCommand(peer, input);
                reply(peer, "+OK\r\n");
                first.get(5, TimeUnit.SECONDS);
                expectCommand(input, "INCR", "counter");
                reply(peer, "-MOVED 1 127.0.0.1:6379\r\n-WRONGTYPE invalid type\r\n+OK\r\n:1\r\n");
                var error = assertInstanceOf(TargetCommandRejectedException.class, failure(rejected));
                assertEquals(1, error.index());
                assertEquals(2, error.rejected());
                assertEquals("WRONGTYPE", error.errorWord());
                assertEquals("c", error.key());
                later.get(5, TimeUnit.SECONDS);
                assertEquals(5, meters.get("sync_cluster_target_flush_commands").summary().totalAmount());
                // A Redis error leaves this connection aligned. Never replay the other source's INCR.
                var next = channels.submit(endpoint, 1, List.of(set("fresh", 6)));
                expect(input, "fresh", 6);
                reply(peer, "+OK\r\n");
                next.get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void oneReplyOpensOneSlotAcrossSourcesEvenBeforeTheGroupCompletes() throws Exception {
        try (var slow = listen(); var fast = listen(); var channels = channels(() -> 2)) {
            var node = endpoint(slow);
            var first = channels.submit(node, 1, List.of(set("a", 1), set("b", 2)));
            var admission = CompletableFuture.supplyAsync(() -> channels.submitAll(List.of(
                    new ClusterWriteWindow.Submission(node, 2, List.of(set("c", 3), set("d", 4))),
                    new ClusterWriteWindow.Submission(endpoint(fast), 3, List.of(set("fast", 5))))));
            var second = admission.thenCompose(List::getFirst);
            try (var peer = accept(slow)) {
                var input = input(peer);
                expect(input, "a", 1);
                expect(input, "b", 2);
                assertNoCommand(peer, input);

                try (var other = accept(fast)) {
                    expect(input(other), "fast", 5);
                    reply(other, "+OK\r\n");
                    assertFalse(admission.isDone());
                }
                reply(peer, "-WRONGTYPE rejected\r\n");
                expect(input, "c", 3);
                assertFalse(first.isDone());
                assertFalse(admission.isDone());
                assertNoCommand(peer, input);
                reply(peer, "+OK\r\n");
                expect(input, "d", 4);
                admission.get(5, TimeUnit.SECONDS).getLast().get(5, TimeUnit.SECONDS);
                var rejected = assertInstanceOf(TargetCommandRejectedException.class, failure(first));
                assertEquals(0, rejected.index());
                assertFalse(second.isDone());
                reply(peer, "+OK\r\n+OK\r\n");
                second.get(5, TimeUnit.SECONDS);
                assertEquals(2, meters.get("sync_cluster_target_pipeline_outstanding").summary().max());
                assertTrue(meters.get("sync_cluster_target_pipeline_wait").timer().count() > 0);
            }
        }
    }

    @Test
    void growingWakesTheWriterAndShrinkingDrainsExistingCommands() throws Exception {
        var limit = new AtomicInteger(1);
        try (var server = listen(); var channels = channels(limit::get)) {
            var result = async(channels, endpoint(server), 1,
                    List.of(set("a", 1), set("b", 2), set("c", 3), set("d", 4)));
            try (var peer = accept(server)) {
                var input = input(peer);
                expect(input, "a", 1);
                assertNoCommand(peer, input);
                limit.set(3);
                channels.limitsUpdated();
                expect(input, "b", 2);
                expect(input, "c", 3);
                limit.set(1);
                channels.limitsUpdated();
                reply(peer, "+OK\r\n+OK\r\n");
                assertNoCommand(peer, input);
                reply(peer, "+OK\r\n");
                expect(input, "d", 4);
                reply(peer, "+OK\r\n");
                result.get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void disconnectInTheMiddleOfAGroupOnlyMarksTheFollowingGroupAsUnsent() throws Exception {
        try (var server = listen(); var channels = channels(() -> 1)) {
            var first = async(channels, endpoint(server), 1, List.of(set("a", 1), set("b", 2)));
            CompletableFuture<Void> next;
            try (var peer = accept(server)) {
                var input = input(peer);
                expect(input, "a", 1);
                next = async(channels, endpoint(server), 2, List.of(set("c", 3)));
                assertNoCommand(peer, input);
            }
            assertFalse(assertInstanceOf(IOException.class,
                    failure(first)) instanceof ClusterTargetChannels.NotSentException);
            assertInstanceOf(ClusterTargetChannels.NotSentException.class, failure(next));
        }
    }

    @Test
    void sendsAMixedGroupAndBroadcastWithDifferentReplyTypes() throws Exception {
        try (var server = listen(); var channels = channels(() -> 10)) {
            var endpoint = endpoint(server);
            var mixed = channels.submit(endpoint, 0, List.of(command(0, "SET", "k", "v", "NX"),
                    command(1, "HSET", "h", "field", "v"), command(2, "SET", "k2", "v2", "PX", "60000"),
                    command(3, "LPOP", "l", "2"), set("plain", 1)));
            var broadcast = channels.submit(endpoint, 0,
                    List.of(command(CommandPlan.ALL_MASTERS_SLOT, "FUNCTION", "LOAD", "REPLACE", "script")));
            try (var peer = accept(server)) {
                var input = input(peer);
                expectCommand(input, "SET", "k", "v", "NX");
                expectCommand(input, "HSET", "h", "field", "v");
                expectCommand(input, "SET", "k2", "v2", "PX", "60000");
                expectCommand(input, "LPOP", "l", "2");
                expect(input, "plain", 1);
                expectCommand(input, "FUNCTION", "LOAD", "REPLACE", "script");
                reply(peer, "$-1\r\n:1\r\n+OK\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n+OK\r\n");
                mixed.get(5, TimeUnit.SECONDS);
                assertFalse(broadcast.isDone());
                reply(peer, "$3\r\nlib\r\n");
                broadcast.get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void keepsAPlannedTransactionTogetherEvenWhenItExceedsThePipelineSize() throws Exception {
        var planner = new SourceTransactionPlanner(new KeyFilter(List.of(), List.of()), true,
                new SyncCommandPolicy(false, true, Set.of(), "v3"), 0);
        var transaction = new SourceTransactionAssembler.Unit(true, List.of(
                new ReplicationCommand("SET", List.of(bytes("SET"), bytes("k"), bytes("1")), 1, 2),
                new ReplicationCommand("INCR", List.of(bytes("INCR"), bytes("k")), 3, 4)), 0, 5);
        var commands = planner.plan(transaction, 0).plan().commands();
        assertEquals(2, commands.size());
        try (var server = listen(); var channels = channels(() -> 1)) {
            var endpoint = endpoint(server);
            var group = async(channels, endpoint, commands.getFirst().slot(), commands);
            try (var peer = accept(server)) {
                var input = input(peer);
                expect(input, "k", 1);
                var later = async(channels, endpoint, 1, List.of(set("other", 3)));
                assertNoCommand(peer, input);
                reply(peer, "+OK\r\n");
                expectCommand(input, "INCR", "k");
                assertFalse(group.isDone());
                assertNoCommand(peer, input);
                reply(peer, ":2\r\n");
                expect(input, "other", 3);
                reply(peer, "+OK\r\n");
                group.get(5, TimeUnit.SECONDS);
                later.get(5, TimeUnit.SECONDS);
                assertEquals(3, meters.get("sync_cluster_target_flush_commands").summary().count());
            }
        }
    }

    @Test
    void lostReplyFailsAllUnconfirmedGroupsWithoutAutomaticResend() throws Exception {
        try (var server = listen(); var channels = channels(() -> 2)) {
            var endpoint = endpoint(server);
            var first = channels.submit(endpoint, 1, List.of(set("a", 1)));
            var second = channels.submit(endpoint, 1, List.of(set("b", 2)));
            try (var peer = accept(server)) {
                var input = input(peer);
                expect(input, "a", 1);
                expect(input, "b", 2);
            }
            assertInstanceOf(IOException.class, failure(first));
            assertInstanceOf(IOException.class, failure(second));
            var replacement = channels.submit(endpoint, 1, List.of(set("c", 3)));
            try (var peer = accept(server)) {
                expect(input(peer), "c", 3);
                reply(peer, "+OK\r\n");
                replacement.get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void disconnectDistinguishesAnUnansweredWriteFromAGroupThatNeverStarted() throws Exception {
        var blocked = new CountDownLatch(1);
        var caller = new java.util.concurrent.atomic.AtomicReference<Thread>();
        try (var server = listen(); var channels = channels(() -> {
            if (Thread.currentThread() == caller.get())
                blocked.countDown();
            return 1;
        })) {
            var endpoint = endpoint(server);
            var uncertain = channels.submit(endpoint, 0, List.of(command(0, "INCR", "a")));
            var unsent = CompletableFuture.supplyAsync(() -> {
                caller.set(Thread.currentThread());
                return channels.submit(endpoint, 1, List.of(command(1, "INCR", "b")));
            }).thenCompose(f -> f);
            try (var peer = accept(server)) {
                expectCommand(input(peer), "INCR", "a");
                assertTrue(blocked.await(5, TimeUnit.SECONDS));
            }
            var lost = assertInstanceOf(IOException.class, failure(uncertain));
            assertFalse(lost instanceof ClusterTargetChannels.NotSentException);
            var skipped = assertInstanceOf(ClusterTargetChannels.NotSentException.class, failure(unsent));
            assertSame(lost, skipped.getCause());
            var next = channels.submit(endpoint, 0, List.of(set("fresh", 1)));
            try (var peer = accept(server)) {
                expect(input(peer), "fresh", 1);
                reply(peer, "+OK\r\n");
                next.get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void aLateReplyAfterLeaseRevocationCannotConfirmOrReopen() throws Exception {
        try (var server = listen(); var channels = channels(() -> 4)) {
            var endpoint = endpoint(server);
            var first = channels.submit(endpoint, 0, List.of(set("a", 1)));
            try (var peer = accept(server)) {
                expect(input(peer), "a", 1);
                lease.revoke();
                try {
                    reply(peer, "+OK\r\n");
                } catch (IOException alreadyClosed) {
                    // The writer may notice revocation immediately after flushing the SET.
                }
                assertInstanceOf(LeaseGuard.LeaseLostException.class, failure(first));
                assertInstanceOf(LeaseGuard.LeaseLostException.class,
                        failure(channels.submit(endpoint, 0, List.of(set("a", 2)))));
            }
        }
    }

    @Test
    void anUnexpectedReplyCannotConfirmAnUnconditionalSet() throws Exception {
        try (var server = listen(); var channels = channels(() -> 2)) {
            var pending = channels.submit(endpoint(server), 0, List.of(set("k", 1)));
            try (var peer = accept(server)) {
                expect(input(peer), "k", 1);
                reply(peer, ":1\r\n");
                assertInstanceOf(RespProtocolException.class, failure(pending));
            }
        }
    }

    @org.junit.jupiter.api.RepeatedTest(20)
    void blocksDestructiveGroupsBeforeSendingAndCloseReleasesOutstandingReads() throws Exception {
        try (var server = listen(); var channels = channels(() -> 10)) {
            var endpoint = endpoint(server);
            assertInstanceOf(IllegalArgumentException.class,
                    failure(channels.submit(endpoint, 0, List.of())));
            var blocked = failure(channels.submit(endpoint, 0,
                    List.of(set("never", 1), command(CommandPlan.ALL_MASTERS_SLOT, "FLUSHDB"))));
            assertEquals("BLOCKED_DESTRUCTIVE_BATCH_CONFIRMATION",
                    assertInstanceOf(SyncBlockedException.class, blocked).reason());
            var first = channels.submit(endpoint, 0, List.of(set("k", 1)));
            try (var peer = accept(server)) {
                expect(input(peer), "k", 1);
                channels.close();
                assertThrows(CancellationException.class, () -> first.get(5, TimeUnit.SECONDS));
                assertEquals(-1, peer.getInputStream().read());
                assertThrows(CancellationException.class,
                        () -> channels.submit(endpoint, 0, List.of(set("k", 2))).join());
            }
        }
    }

    private static CompletableFuture<Void> async(ClusterTargetChannels channels, RedisEndpoint endpoint, int slot,
            List<CommandPlan.PlannedCommand> commands) {
        return CompletableFuture.supplyAsync(() -> channels.submit(endpoint, slot, commands)).thenCompose(f -> f);
    }

    private ClusterTargetChannels channels(IntSupplier pipelineSize) {
        lease.grant(Duration.ofMinutes(1));
        var profile = new WorkerRedisConnectionProfile(2, WorkerClusterMode.CLUSTER, List.of(), null,
                null, "NONE", null);
        return new ClusterTargetChannels(profile, 42, Duration.ofSeconds(5), Duration.ofSeconds(10),
                lease, pipelineSize, meters);
    }

    private static ServerSocket listen() throws IOException {
        var listener = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"));
        listener.setSoTimeout(5000);
        return listener;
    }

    private static RedisEndpoint endpoint(ServerSocket server) {
        return new RedisEndpoint("127.0.0.1", server.getLocalPort());
    }

    private static Socket accept(ServerSocket server) throws IOException {
        Socket peer = server.accept();
        peer.setSoTimeout(5000);
        return peer;
    }

    private static RespCodec input(Socket peer) throws IOException {
        return new RespCodec(new BufferedInputStream(peer.getInputStream()), peer.getOutputStream());
    }

    private static void assertNoCommand(Socket peer, RespCodec input) throws IOException {
        int timeout = peer.getSoTimeout();
        try {
            peer.setSoTimeout(150);
            assertThrows(java.net.SocketTimeoutException.class, () -> input.readCommandArguments(1024, 10));
        } finally {
            peer.setSoTimeout(timeout);
        }
    }

    private static void expect(RespCodec input, String key, int value) throws IOException {
        expectCommand(input, "SET", key, Integer.toString(value));
    }

    private static void expectCommand(RespCodec input, String... expected) throws IOException {
        var args = input.readCommandArguments(1024, 10);
        assertEquals(List.of(expected),
                args.stream().map(arg -> new String(arg, StandardCharsets.US_ASCII)).toList());
    }

    private static CommandPlan.PlannedCommand command(int slot, String... arguments) {
        return new CommandPlan.PlannedCommand(slot, java.util.Arrays.stream(arguments)
                .map(ClusterTargetChannelsTest::bytes).toList());
    }

    private static CommandPlan.PlannedCommand set(String key, int value) {
        return new CommandPlan.PlannedCommand(0, List.of(bytes("SET"), bytes(key), bytes(Integer.toString(value))));
    }

    private static void reply(Socket peer, String message) throws IOException {
        peer.getOutputStream().write(bytes(message));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }

    private static Throwable failure(CompletableFuture<Void> result) {
        return assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS)).getCause();
    }
}
