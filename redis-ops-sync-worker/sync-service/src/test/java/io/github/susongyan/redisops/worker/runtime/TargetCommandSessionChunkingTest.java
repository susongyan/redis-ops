package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.CommandPlan;
import io.github.susongyan.redisops.worker.protocol.RespCodec;
import org.junit.jupiter.api.Test;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Loopback tests for standalone MULTI chunks (ADR-051) and Cluster duplex pipelines (ADR-061).
 * Verify ordered replies, refusal indices and socket teardown on lease loss.
 */
class TargetCommandSessionChunkingTest {
    private static final TargetFence FENCE = new TargetFence("epoch-51", 1, "runtime-1", "worker-1",
            Instant.ofEpochMilli(1_700_000_000_000L));

    @Test
    void expiredPrecheckCannotStartAnotherDeleteBatch() throws Exception {
        try (var server = new FakeRedisTarget(FENCE)) {
            var checks = new AtomicInteger();
            try (var session = clusterSession(server)) {
                var keys = Collections.nCopies(1001, "reserved".getBytes(StandardCharsets.US_ASCII));
                assertThrows(java.util.concurrent.CancellationException.class, () -> session.deletePrecheckKeys(keys,
                        () -> {
                            if (checks.incrementAndGet() == 2)
                                throw new java.util.concurrent.CancellationException();
                        }));
            }
            server.awaitClosed();
            assertNull(server.failure.get());
            assertEquals(1000, server.receivedKeys.size());
        }
    }

    @Test
    void sharedPipelineChecksLeaseOncePerReplyGroupButStillValidatesEveryReply() throws Exception {
        var clockReads = new AtomicInteger();
        var lease = new LeaseGuard(clockReads::incrementAndGet, Duration.ZERO);
        lease.grant(Duration.ofSeconds(60));
        try (var server = new FakeRedisTarget(FENCE); var session = clusterSession(server)) {
            var commands = setCommands(1000, "v");
            server.holdPipelineCount = commands.size();
            server.execErrors = Map.of(999, "WRONGTYPE last command refused");
            int start = clockReads.get();
            session.writePipelineBuffered(commands, lease);
            session.flushPipeline(lease);
            assertEquals(commands.size() + 1, clockReads.get() - start);

            int beforeReplies = clockReads.get();
            var rejected = session.readPipelineReplies(commands, lease);
            assertEquals(999, rejected.index());
            assertEquals(1, clockReads.get() - beforeReplies);
            lease.revoke();
            assertThrows(LeaseGuard.LeaseLostException.class, () -> session.readPipelineReplies(commands, lease));
        }
    }

    @Test
    void singleChunkApplyMultiAndPipelineIssueSingleFlush() throws Exception {
        // Hold all transaction replies until EXEC arrives: any premature client read would deadlock until timeout.
        try (var server = new FakeRedisTarget(FENCE)) {
            server.holdUntilExec = true;
            try (var session = standaloneSession(server)) {
                LeaseGuard lease = validLease();
                session.applyMulti(setCommands(100, "v"), FENCE, lease);
                session.applyMulti(setCommands(1000, "v"), FENCE, lease);
            }
            server.awaitClosed();
            assertNull(server.failure.get());
            assertEquals(2, server.multiCount.get());
            assertEquals(2, server.execCount.get());
            assertEquals(List.of(100, 1000), server.commandsPerMulti);
        }

        // Even with all replies held back the entire group must reach the target.
        try (var server = new FakeRedisTarget(FENCE)) {
            server.holdPipelineCount = 250;
            try (var session = clusterSession(server)) {
                session.applyPipeline(setCommands(250, "v"), validLease());
            }
            server.awaitClosed();
            assertNull(server.failure.get());
            assertEquals(0, server.multiCount.get());
            assertEquals(250, server.receivedKeys.size());
        }
    }

    @Test
    void multiChunkApplyMultiHandlesOverThreeThousandCommandsAndByteChunksAtomically() throws Exception {
        try (var server = new FakeRedisTarget(FENCE)) {
            // Withhold every reply until EXEC. A hidden count or byte limit would deadlock.
            server.holdUntilExec = true;
            try (var session = standaloneSession(server)) {
                LeaseGuard lease = validLease();
                session.applyMulti(setCommands(3250, "val"), FENCE, lease);

                // Reuse the same session for byte-chunked payloads: 5 x 600 KiB + 1 x 2 MiB (> 1 MiB chunk cap).
                server.multiReplyBarriers = List.of();
                List<CommandPlan.PlannedCommand> bigBatch = new ArrayList<>();
                byte[] sixHundredK = new byte[600 * 1024];
                for (int i = 0; i < 5; i++)
                    bigBatch.add(setCommand("big:" + i, sixHundredK));
                bigBatch.add(setCommand("oversized:0", new byte[2 * 1024 * 1024]));
                session.applyMulti(bigBatch, FENCE, lease);
            }
            server.awaitClosed();
            assertNull(server.failure.get());
            assertEquals(2, server.multiCount.get());
            assertEquals(2, server.execCount.get());
            assertEquals(List.of(3250, 6), server.commandsPerMulti);
            assertEquals("k:0", server.receivedKeys.get(0));
            assertEquals("k:3249", server.receivedKeys.get(3249));
            assertEquals("big:0", server.receivedKeys.get(3250));
            assertEquals("oversized:0", server.receivedKeys.get(3255));
        }
    }

    @Test
    void multiChunkApplyMultiReportsExactGlobalIndexAndCountForNonFirstChunkErrors() throws Exception {
        // Exec-time errors in chunk 2 (1234) and chunk 4 (3050).
        try (var server = new FakeRedisTarget(FENCE)) {
            server.execErrors = Map.of(
                    1234, "WRONGTYPE Operation against a key holding the wrong kind of value",
                    3050, "WRONGTYPE second failure");
            try (var session = standaloneSession(server)) {
                LeaseGuard lease = validLease();
                var rejected = assertThrows(TargetCommandRejectedException.class,
                        () -> session.applyMulti(setCommands(3100, "v"), FENCE, lease));
                assertEquals(1234, rejected.index());
                assertEquals(2, rejected.rejected());
                assertTrue(rejected.partial());
                assertEquals("WRONGTYPE", rejected.errorWord());
                assertEquals("k:1234", rejected.key());

                // Every reply was drained, so the same session remains usable.
                server.execErrors = Map.of();
                session.applyMulti(setCommands(3, "ok"), FENCE, lease);
            }
            server.awaitClosed();
            assertNull(server.failure.get());
            assertEquals(List.of(3100, 3), server.commandsPerMulti);
        }

        // Queue-time errors in chunk 2 (1500) and chunk 3 (2499).
        try (var server = new FakeRedisTarget(FENCE)) {
            server.queueErrors = Map.of(
                    1500, "ERR wrong number of arguments",
                    2499, "ERR second queue failure");
            try (var session = standaloneSession(server)) {
                LeaseGuard lease = validLease();
                var rejected = assertThrows(TargetCommandRejectedException.class,
                        () -> session.applyMulti(setCommands(2500, "v"), FENCE, lease));
                assertEquals(1500, rejected.index());
                assertEquals(2, rejected.rejected());
                assertFalse(rejected.partial());
                assertEquals("ERR", rejected.errorWord());
                assertEquals("k:1500", rejected.key());

                // Session stays clean after EXECABORT replies are drained.
                server.queueErrors = Map.of();
                session.applyMulti(setCommands(2, "ok"), FENCE, lease);
            }
            server.awaitClosed();
            assertNull(server.failure.get());
            assertEquals(List.of(2500, 2), server.commandsPerMulti);
        }
    }

    @Test
    void clusterPipelineDrainsAllRepliesAndKeepsGlobalErrorIndices() throws Exception {
        try (var server = new FakeRedisTarget(FENCE)) {
            try (var session = clusterSession(server)) {
                LeaseGuard lease = validLease();
                session.applyPipeline(setCommands(3250, "v"), lease);

                List<CommandPlan.PlannedCommand> bigBatch = new ArrayList<>();
                byte[] sixHundredK = new byte[600 * 1024];
                for (int i = 0; i < 5; i++)
                    bigBatch.add(setCommand("pbig:" + i, sixHundredK));
                bigBatch.add(setCommand("poversized:0", new byte[2 * 1024 * 1024]));
                session.applyPipeline(bigBatch, lease);

                // Include refusals on both sides of the former count boundaries.
                server.resetPipelineErrors(Map.of(
                        1005, "WRONGTYPE chunk 2",
                        2500, "WRONGTYPE chunk 3",
                        3099, "WRONGTYPE chunk 4"));
                var rejected = assertThrows(TargetCommandRejectedException.class,
                        () -> session.applyPipeline(setCommands(3100, "v"), lease));
                assertEquals(1005, rejected.index());
                assertEquals(3, rejected.rejected());
                assertEquals("WRONGTYPE", rejected.errorWord());
                assertEquals("k:1005", rejected.key());

                // All chunk replies were consumed; the connection stays usable.
                server.resetPipelineErrors(Map.of());
                session.applyPipeline(setCommands(4, "ok"), lease);
            }
            server.awaitClosed();
            assertNull(server.failure.get());
            assertEquals(0, server.multiCount.get());
            assertEquals(0, server.execCount.get());
            assertEquals(3250 + 6 + 3100 + 4, server.receivedKeys.size());
        }
    }

    @Test
    void clusterWriterDoesNotWaitAtTheOldCountOrByteWindow() throws Exception {
        var large = new ArrayList<CommandPlan.PlannedCommand>();
        byte[] payload = new byte[1280 * 1024];
        for (int i = 0; i < 6; i++)
            large.add(setCommand("large-" + i, payload));
        for (var commands : List.of(large, setCommands(2001, "v"))) {
            try (var server = new FakeRedisTarget(FENCE)) {
                // Withhold even the first reply until the entire logical group has arrived.
                server.holdPipelineCount = commands.size();
                int last = commands.size() - 1;
                server.resetPipelineErrors(Map.of(last, "ERR final"));
                try (var session = clusterSession(server)) {
                    var rejection = assertThrows(TargetCommandRejectedException.class,
                            () -> session.applyPipeline(commands, validLease()));
                    assertEquals(last, rejection.index());
                    assertEquals(1, rejection.rejected());
                }
                server.awaitClosed();
                assertNull(server.failure.get());
                assertEquals(commands.size(), server.receivedKeys.size());
            }
        }
    }

    @Test
    void largeClusterCommandsCanAllArriveBeforeTheFirstReplyAndStillReportErrorsInOrder() throws Exception {
        byte[] payload = new byte[1024 * 1024];
        var batch = List.of(setCommand("a", payload), setCommand("b", payload), setCommand("c", payload));
        try (var server = new FakeRedisTarget(FENCE)) {
            // Every SET exceeds the old byte window. Waiting per command here would time out.
            server.holdPipelineCount = 3;
            server.resetPipelineErrors(Map.of(1, "WRONGTYPE second", 2, "ERR third"));
            try (var session = clusterSession(server)) {
                var error = assertThrows(TargetCommandRejectedException.class,
                        () -> session.applyPipeline(batch, validLease()));
                assertEquals(1, error.index());
                assertEquals("WRONGTYPE", error.errorWord());
                assertEquals(2, error.rejected());
                server.holdPipelineCount = 0;
                server.resetPipelineErrors(Map.of());
                session.applyPipeline(List.of(setCommand("d", payload)), validLease());
            }
            server.awaitClosed();
            assertNull(server.failure.get());
            assertEquals(List.of("a", "b", "c", "d"), server.receivedKeys);
        }
    }

    @Test
    void leaseLossBeforeTheNextCommandOrFinalFlushDiscardsBufferedCommands() throws Exception {
        // Grant and the first write are valid. Expire either before the second write or before flush.
        for (int validReads : List.of(2, 3)) {
            try (var server = new FakeRedisTarget(FENCE)) {
                var reads = new AtomicInteger();
                var lease = new LeaseGuard(() -> reads.incrementAndGet() <= validReads
                        ? 0L
                        : Duration.ofSeconds(2).toNanos(), Duration.ZERO);
                lease.grant(Duration.ofSeconds(1));
                try (var session = clusterSession(server)) {
                    assertThrows(LeaseGuard.LeaseLostException.class,
                            () -> session.applyPipeline(setCommands(2, "small"), lease));
                    server.awaitClosed();
                    assertNull(server.failure.get());
                    assertTrue(server.receivedKeys.isEmpty());
                }
            }
        }
    }

    @Test
    void lossOfLeaseBetweenLargeCommandsClosesTheSocketAndUnblocksTheReader() throws Exception {
        try (var server = new FakeRedisTarget(FENCE)) {
            server.holdPipelineCount = 2;
            var reads = new AtomicInteger();
            var lease = new LeaseGuard(() -> reads.incrementAndGet() <= 2 ? 0L : Duration.ofSeconds(2).toNanos(),
                    Duration.ZERO);
            lease.grant(Duration.ofSeconds(1));
            byte[] payload = new byte[600 * 1024];
            try (var session = clusterSession(server)) {
                assertThrows(LeaseGuard.LeaseLostException.class, () -> session.applyPipeline(
                        List.of(setCommand("a", payload), setCommand("b", payload)), lease));
                server.awaitClosed();
                // The first payload may have reached Redis without its final buffered CRLF.
                assertTrue(server.receivedKeys.isEmpty() || server.receivedKeys.equals(List.of("a")));
            }
        }
    }

    @Test
    void missingReplyInAClusterPipelineDiscardsTheConnection() throws Exception {
        try (var server = new FakeRedisTarget(FENCE)) {
            server.disconnectAt = 2;
            byte[] payload = new byte[600 * 1024];
            try (var session = clusterSession(server)) {
                assertThrows(IOException.class, () -> session.applyPipeline(
                        List.of(setCommand("a", payload), setCommand("b", payload)), validLease()));
                assertThrows(IOException.class, () -> session.applyPipeline(setCommands(1, "v"), validLease()));
            }
            server.awaitClosed();
            assertNull(server.failure.get());
            assertEquals(List.of("a", "b"), server.receivedKeys);
        }
    }

    @Test
    void midChunkLeaseExpiryClosesSocketWithoutSendingExec() throws Exception {
        try (var server = new FakeRedisTarget(FENCE)) {
            AtomicInteger clockReads = new AtomicInteger();
            // Reads 1 (grant), 2 (applyMulti entry), 3 (first command) stay at t=0; read 4 (second command) expires the
            // 1s lease.
            LeaseGuard expiringLease = new LeaseGuard(
                    () -> clockReads.incrementAndGet() <= 3 ? 0L : Duration.ofSeconds(10).toNanos(),
                    Duration.ZERO);
            expiringLease.grant(Duration.ofSeconds(1));

            try (var session = standaloneSession(server)) {
                assertThrows(LeaseGuard.LeaseLostException.class,
                        () -> session.applyMulti(setCommands(2500, "v"), FENCE, expiringLease));
            }
            server.awaitClosed();
            assertNull(server.failure.get());
            assertEquals(0, server.execCount.get());
            assertTrue(server.receivedKeys.size() <= 1);
        }
    }

    private static TargetCommandSession standaloneSession(FakeRedisTarget server) throws IOException {
        var endpoint = new RedisEndpoint("127.0.0.1", server.port());
        var profile = new WorkerRedisConnectionProfile(2L, WorkerClusterMode.STANDALONE,
                List.of("127.0.0.1:" + server.port()), null, null, "NONE", null);
        return new TargetCommandSession(profile, endpoint, 0, 51L, Duration.ofSeconds(5), Duration.ofSeconds(10));
    }

    private static TargetCommandSession clusterSession(FakeRedisTarget server) throws IOException {
        var endpoint = new RedisEndpoint("127.0.0.1", server.port());
        var profile = new WorkerRedisConnectionProfile(2L, WorkerClusterMode.CLUSTER,
                List.of("127.0.0.1:" + server.port()), null, null, "NONE", null);
        return TargetCommandSession.clusterSlot(profile, endpoint, 51L, Duration.ofSeconds(5), Duration.ofSeconds(10),
                "c0", 0);
    }

    private static LeaseGuard validLease() {
        LeaseGuard guard = new LeaseGuard(Duration.ZERO);
        guard.grant(Duration.ofMinutes(5));
        return guard;
    }

    private static List<CommandPlan.PlannedCommand> setCommands(int count, String value) {
        byte[] set = "SET".getBytes(StandardCharsets.US_ASCII);
        byte[] val = value.getBytes(StandardCharsets.UTF_8);
        List<CommandPlan.PlannedCommand> commands = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            commands.add(new CommandPlan.PlannedCommand(-1,
                    List.of(set, ("k:" + i).getBytes(StandardCharsets.UTF_8), val)));
        }
        return commands;
    }

    private static CommandPlan.PlannedCommand setCommand(String key, byte[] value) {
        return new CommandPlan.PlannedCommand(-1,
                List.of("SET".getBytes(StandardCharsets.US_ASCII), key.getBytes(StandardCharsets.UTF_8), value));
    }

    private static final class FakeRedisTarget implements AutoCloseable {
        private final ServerSocket listener;
        private final byte[] fenceBytes;
        private final Thread worker;
        private final CountDownLatch closed = new CountDownLatch(1);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final AtomicInteger multiCount = new AtomicInteger();
        final AtomicInteger execCount = new AtomicInteger();
        final List<Integer> commandsPerMulti = Collections.synchronizedList(new ArrayList<>());
        final List<String> receivedKeys = Collections.synchronizedList(new ArrayList<>());

        volatile boolean holdUntilExec;
        volatile int holdPipelineCount;
        volatile int disconnectAt;
        volatile List<Integer> multiReplyBarriers = List.of();
        volatile Map<Integer, String> queueErrors = Map.of();
        volatile Map<Integer, String> execErrors = Map.of();
        private final AtomicInteger pipelineIndex = new AtomicInteger();

        FakeRedisTarget(TargetFence fence) throws IOException {
            this.listener = new ServerSocket(0, 8, InetAddress.getLoopbackAddress());
            this.fenceBytes = fence.encode();
            this.worker = new Thread(this::serve, "fake-redis-target");
            this.worker.setDaemon(true);
            this.worker.start();
        }

        int port() {
            return listener.getLocalPort();
        }

        void resetPipelineErrors(Map<Integer, String> errors) {
            this.execErrors = errors;
            this.pipelineIndex.set(0);
        }

        void awaitClosed() throws InterruptedException {
            assertTrue(closed.await(10, TimeUnit.SECONDS), "fake redis target did not finish");
        }

        private void serve() {
            try (Socket socket = listener.accept()) {
                socket.setTcpNoDelay(true);
                var in = new BufferedInputStream(socket.getInputStream(), 64 * 1024);
                OutputStream rawOut = socket.getOutputStream();
                var codec = new RespCodec(in, rawOut);
                var held = new ByteArrayOutputStream();
                boolean inMulti = false;
                int txCommands = 0;
                boolean txAborted = false;
                int pipelineHeld = 0;
                int barrierCursor = 0;

                while (true) {
                    List<byte[]> args;
                    try {
                        args = codec.readCommandArguments(16 * 1024 * 1024, 1_000_000);
                    } catch (EOFException eof) {
                        break;
                    }
                    String verb = new String(args.get(0), StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT);
                    if ("SELECT".equals(verb)) {
                        writeSimple(rawOut, "+OK\r\n");
                        rawOut.flush();
                    } else if ("DEL".equals(verb) && !inMulti) {
                        receivedKeys.add(new String(args.get(1), StandardCharsets.UTF_8));
                        writeSimple(rawOut, ":1\r\n");
                        rawOut.flush();
                    } else if ("MULTI".equals(verb)) {
                        multiCount.incrementAndGet();
                        inMulti = true;
                        txCommands = 0;
                        txAborted = false;
                        barrierCursor = 0;
                        if (holdUntilExec || !multiReplyBarriers.isEmpty()) {
                            writeSimple(held, "+OK\r\n");
                        } else {
                            writeSimple(rawOut, "+OK\r\n");
                            rawOut.flush();
                        }
                    } else if ("EXEC".equals(verb)) {
                        execCount.incrementAndGet();
                        commandsPerMulti.add(txCommands);
                        inMulti = false;
                        OutputStream dst = rawOut;
                        if (held.size() > 0) {
                            // Replies held back for a barrier go out ahead of the EXEC reply.
                            held.writeTo(rawOut);
                            held.reset();
                        }
                        if (txAborted) {
                            writeSimple(dst, "-EXECABORT Transaction discarded because of previous errors.\r\n");
                        } else {
                            writeSimple(dst, "*" + txCommands + "\r\n");
                            Map<Integer, String> errors = execErrors;
                            for (int i = 0; i < txCommands; i++) {
                                String err = errors.get(i);
                                writeSimple(dst, err == null ? "+OK\r\n" : "-" + err + "\r\n");
                            }
                        }
                        rawOut.flush();
                    } else if (inMulti) {
                        int idx = txCommands++;
                        if (args.size() > 1)
                            receivedKeys.add(new String(args.get(1), StandardCharsets.UTF_8));
                        String qErr = queueErrors.get(idx);
                        String reply;
                        if (qErr != null) {
                            txAborted = true;
                            reply = "-" + qErr + "\r\n";
                        } else {
                            reply = "+QUEUED\r\n";
                        }
                        List<Integer> barriers = multiReplyBarriers;
                        if (holdUntilExec) {
                            writeSimple(held, reply);
                        } else if (!barriers.isEmpty()) {
                            writeSimple(held, reply);
                            if (barrierCursor < barriers.size() && txCommands == barriers.get(barrierCursor)) {
                                held.writeTo(rawOut);
                                held.reset();
                                rawOut.flush();
                                barrierCursor++;
                            }
                        } else {
                            writeSimple(rawOut, reply);
                            rawOut.flush();
                        }
                    } else {
                        int idx = pipelineIndex.getAndIncrement();
                        if (args.size() > 1)
                            receivedKeys.add(new String(args.get(1), StandardCharsets.UTF_8));
                        if (idx + 1 == disconnectAt)
                            return;
                        String err = execErrors.get(idx);
                        String reply = err == null ? "+OK\r\n" : "-" + err + "\r\n";
                        int holdTarget = holdPipelineCount;
                        if (holdTarget > 0) {
                            writeSimple(held, reply);
                            pipelineHeld++;
                            if (pipelineHeld == holdTarget) {
                                held.writeTo(rawOut);
                                held.reset();
                                rawOut.flush();
                                pipelineHeld = 0;
                            }
                        } else {
                            writeSimple(rawOut, reply);
                            rawOut.flush();
                        }
                    }
                }
            } catch (Throwable error) {
                if (!listener.isClosed())
                    failure.set(error);
            } finally {
                closed.countDown();
            }
        }

        private static void writeSimple(OutputStream out, String resp) throws IOException {
            out.write(resp.getBytes(StandardCharsets.US_ASCII));
        }

        private static void writeBulk(OutputStream out, byte[] data) throws IOException {
            writeSimple(out, "$" + data.length + "\r\n");
            out.write(data);
            writeSimple(out, "\r\n");
        }

        @Override
        public void close() throws IOException {
            listener.close();
            try {
                worker.join(5000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
