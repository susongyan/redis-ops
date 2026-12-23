package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;

import io.github.susongyan.redisops.worker.protocol.RespCodec;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;
import io.github.susongyan.redisops.worker.runtime.TargetCommandSession.RestoreRequest;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * What a full restore records when the target refuses a RESTORE (ADR-041 §2): the value, the
 * target's reply and its error class, from the fenced transaction as from a Cluster node batch,
 * and what a batch that never lands costs in attempts.
 */
class FullRestoreRejectionTest {
    private static final TargetFence FENCE = new TargetFence("epoch", 1, "runtime-1", "worker-1", Instant.EPOCH);
    private static final LeaseGuard LEASE = new LeaseGuard(Duration.ZERO);

    static {
        LEASE.grant(Duration.ofMinutes(5));
    }
    private static final String BAD_PAYLOAD = "ERR DUMP payload version or checksum are wrong";
    private static final String LOADING = "LOADING Redis is loading the dataset in memory";

    private final List<ScriptedTarget> targets = new ArrayList<>();

    @AfterEach
    void closeTargets() {
        targets.forEach(ScriptedTarget::close);
    }

    @Test
    void aRefusalInThePipelineNamesTheValueAndTheReply() throws Exception {
        ScriptedTarget target = target(new RestorePipeline(
                key -> key.equals("orders:2") ? error(BAD_PAYLOAD) : simple("OK")));
        try (TargetCommandSession session = session(target)) {
            FullRestoreRejectedException refused = assertThrows(FullRestoreRejectedException.class,
                    () -> session.restoreBatch(
                            List.of(request("orders:1", 0), request("orders:2", 4),
                                    request("orders:3", 1)),
                            FENCE, 0, LEASE));
            assertEquals("target rejected RESTORE with \"" + BAD_PAYLOAD + "\" (PERMANENT): RDB type 4 (hash), "
                    + "14 payload bytes, footer RDB version 10, batch item 2 of 3; key=orders:2",
                    refused.getMessage());
            assertEquals(BAD_PAYLOAD, refused.errorText());
            assertEquals(TargetErrorClass.PERMANENT, refused.errorClass());
            assertEquals("orders:2", new String(refused.key(), StandardCharsets.US_ASCII));
            assertEquals(4, refused.rdbType());
            assertEquals(14, refused.payloadBytes());
            assertEquals(10, refused.footerVersion());
            assertEquals(1, refused.index());
            assertEquals(3, refused.batchSize());
        }
        assertEquals(3, count(target, "RESTORE"));
        for (var forbidden : List.of("WATCH", "MULTI", "EXEC", "SET"))
            assertEquals(0, count(target, forbidden));
    }

    @Test
    void staleFullOwnerCannotStartRestoring() throws Exception {
        var target = target(
                (name, args) -> name.equals("GET") ? "$-1\r\n".getBytes(StandardCharsets.US_ASCII) : simple("OK"));
        try (var session = session(target)) {
            assertThrows(TargetCommandSession.FencingException.class,
                    () -> session.restoreBatch(List.of(request("orders:1", 0)), FENCE, 0, LEASE));
        }
        assertEquals(0, count(target, "RESTORE"));
    }

    @Test
    void aclFailureNamesTheRefusedValue() throws Exception {
        ScriptedTarget target = target(new RestorePipeline(key -> key.equals("orders:2")
                ? error("NOPERM no permissions to run the RESTORE command")
                : simple("OK")));
        try (TargetCommandSession session = session(target)) {
            FullRestoreRejectedException refused = assertThrows(FullRestoreRejectedException.class,
                    () -> session.restoreBatch(
                            List.of(request("orders:1", 0), request("orders:2", 1),
                                    request("orders:3", 2)),
                            FENCE, 0, LEASE));
            assertEquals("target rejected RESTORE with \"NOPERM no permissions to run the RESTORE command\" "
                    + "(PERMANENT): RDB type 1 (list), 14 payload bytes, footer RDB version 10, batch item 2 "
                    + "of 3; key=orders:2", refused.getMessage());
        }
        assertEquals(3, count(target, "RESTORE"));
    }

    @Test
    void aTransientRefusalKeepsItsClass() throws Exception {
        ScriptedTarget target = target(new RestorePipeline(key -> error(LOADING)));
        try (TargetCommandSession session = session(target)) {
            FullRestoreRejectedException refused = assertThrows(FullRestoreRejectedException.class,
                    () -> session.restoreBatch(List.of(request("orders:1", 0)), FENCE, 0, LEASE));
            assertEquals(TargetErrorClass.TRANSIENT, refused.errorClass());
            assertTrue(
                    refused.getMessage().startsWith("target rejected RESTORE with \"" + LOADING + "\" (TRANSIENT): "),
                    refused.getMessage());
        }
    }

    @Test
    void aRefusedRestoreInANodeBatchNamesTheValueOnceEveryReplyIsRead() throws Exception {
        String busy = "BUSYKEY Target key name already exists.";
        ScriptedTarget target = target((name,
                arguments) -> name.equals("RESTORE") && arguments.get(1).equals("orders:2")
                        ? error(busy)
                        : simple("OK"));
        try (TargetCommandSession session = TargetCommandSession.clusterSlot(profile(target),
                RedisEndpoint.parse(target.endpoint()), 9L, Duration.ofSeconds(2), Duration.ofSeconds(5), "c1", 0)) {
            FullRestoreRejectedException refused = assertThrows(FullRestoreRejectedException.class,
                    () -> session.restoreNodeBatch(
                            List.of(request("orders:1", 0), request("orders:2", 5),
                                    request("orders:3", 2)),
                            LEASE));
            assertEquals("target rejected RESTORE with \"" + busy + "\" (PERMANENT): RDB type 5 (zset), "
                    + "14 payload bytes, footer RDB version 10, batch item 2 of 3; key=orders:2",
                    refused.getMessage());
            // Every reply was read before the refusal was raised: the next batch lands in step.
            session.restoreNodeBatch(List.of(request("orders:4", 0)), LEASE);
        }
        assertEquals(4, count(target, "RESTORE"));
    }

    @Test
    void aPermanentRefusalFailsTheBatchOnTheFirstAttempt() throws Exception {
        ScriptedTarget target = target(new RestorePipeline(key -> error(BAD_PAYLOAD)));
        FullRestoreRejectedException refused = assertThrows(FullRestoreRejectedException.class,
                () -> restoreThrough(target, List.of(request("orders:1", 0))));
        assertEquals(1, count(target, "RESTORE"), "a refusal the target gives every time is not retried");
        assertEquals("orders:1", new String(refused.key(), StandardCharsets.US_ASCII));
    }

    @Test
    void aTransientRefusalCostsEveryAttemptAndTheFailureNamesThemAll() throws Exception {
        ScriptedTarget target = target(new RestorePipeline(key -> error(LOADING)));
        IOException failure = assertThrows(IOException.class,
                () -> restoreThrough(target, List.of(request("orders:1", 0))));
        assertEquals(3, count(target, "RESTORE"));
        String reason = "target rejected RESTORE with \"" + LOADING + "\" (TRANSIENT): RDB type 0 (string), "
                + "14 payload bytes, footer RDB version 10, batch item 1 of 1; key=orders:1";
        String attempt = " on " + target.endpoint() + ": " + reason;
        assertEquals("the target did not accept a batch of 1 values in 3 attempts (attempt 1" + attempt
                + "; attempt 2" + attempt + "; attempt 3" + attempt + "); key=orders:1", failure.getMessage());
        assertEquals("FULL_SYNCING: IOException: " + failure.getMessage() + " <- FullRestoreRejectedException: "
                + reason, FailureDetail.lastError("FULL_SYNCING", failure));
    }

    @Test
    void anUnreachableTargetIsNamedWithEveryAttemptAndTheLastCause() throws Exception {
        int port;
        try (ServerSocket probe = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = probe.getLocalPort();
        }
        WorkerRedisConnectionProfile unreachable = new WorkerRedisConnectionProfile(9L,
                WorkerClusterMode.STANDALONE, List.of("127.0.0.1:" + port), null, null, "NONE", null);
        IOException failure = assertThrows(IOException.class,
                () -> restoreThrough(unreachable, List.of(request("orders:1", 0))));
        String endpoint = " on 127.0.0.1:" + port + ": ";
        assertTrue(failure.getMessage().startsWith("the target did not accept a batch of 1 values in 3 attempts "
                + "(attempt 1" + endpoint), failure.getMessage());
        assertInstanceOf(ConnectException.class, failure.getCause());
        // The JVM words its messages in its own locale; the class names the failure.
        String refusal = "ConnectException: " + failure.getCause().getMessage();
        assertTrue(failure.getMessage().contains("; attempt 2" + endpoint + refusal), failure.getMessage());
        assertTrue(failure.getMessage().contains("; attempt 3" + endpoint + refusal), failure.getMessage());
        assertTrue(failure.getMessage().endsWith("); key=orders:1"), failure.getMessage());
        assertEquals("FULL_SYNCING: IOException: " + failure.getMessage() + " <- " + refusal,
                FailureDetail.lastError("FULL_SYNCING", failure));
    }

    private ScriptedTarget target(BiFunction<String, List<String>, byte[]> script) throws IOException {
        ScriptedTarget target = new ScriptedTarget(script);
        targets.add(target);
        return target;
    }

    private static int count(ScriptedTarget target, String command) {
        return (int) target.commands.stream().filter(arguments -> arguments.get(0).equals(command)).count();
    }

    private static TargetCommandSession session(ScriptedTarget target) throws IOException {
        return new TargetCommandSession(profile(target), 0, 9L, Duration.ofSeconds(2), Duration.ofSeconds(5));
    }

    private static WorkerRedisConnectionProfile profile(ScriptedTarget target) {
        return new WorkerRedisConnectionProfile(9L, WorkerClusterMode.STANDALONE, List.of(target.endpoint()), null,
                null, "NONE", null);
    }

    /** One lane of the standalone pool against {@code target}: the batch is applied, or the failure surfaces. */
    private static void restoreThrough(ScriptedTarget target, List<RestoreRequest> requests) throws Exception {
        restoreThrough(profile(target), requests);
    }

    private static void restoreThrough(WorkerRedisConnectionProfile profile, List<RestoreRequest> requests)
            throws Exception {
        try (FullRestorePool pool = new FullRestorePool(profile, new RedisDataEndpointResolver(2000), 0, 9L,
                "standalone", Duration.ofSeconds(2), Duration.ofSeconds(5), 1, 16, 1 << 20, 16, 1 << 20, FENCE,
                LEASE, () -> {
                }, () -> {
                }, (lane, keys, bytes) -> {
                })) {
            for (RestoreRequest request : requests)
                pool.submit(request);
            pool.awaitCompletion();
        }
    }

    /** A request for {@code key} with a 14-byte DUMP payload of {@code type} whose trailer names RDB 10. */
    private static RestoreRequest request(String key, int type) {
        byte[] payload = new byte[14];
        payload[0] = (byte) type;
        payload[4] = (byte) 10;
        return new RestoreRequest(key.getBytes(StandardCharsets.US_ASCII), -1, payload);
    }

    private static byte[] simple(String value) {
        return ("+" + value + "\r\n").getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] error(String value) {
        return ("-" + value + "\r\n").getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] bulk(byte[] value) {
        return concat(("$" + value.length + "\r\n").getBytes(StandardCharsets.US_ASCII), value,
                "\r\n".getBytes(StandardCharsets.US_ASCII));
    }

    private static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] part : parts)
            out.writeBytes(part);
        return out.toByteArray();
    }

    private record RestorePipeline(Function<String, byte[]> reply) implements BiFunction<String, List<String>, byte[]> {
        public byte[] apply(String name, List<String> arguments) {
            return switch (name) {
                case "SELECT" -> simple("OK");
                case "GET" -> bulk(FENCE.encode());
                case "RESTORE" -> reply.apply(arguments.get(1));
                default -> null;
            };
        }
    }

    /** A target that answers every command from a script and remembers what it was asked. */
    private static final class ScriptedTarget implements AutoCloseable {
        private final ServerSocket server = new ServerSocket(0, 8, InetAddress.getLoopbackAddress());
        private final List<List<String>> commands = new CopyOnWriteArrayList<>();

        /** {@code script} maps a command to its RESP reply; {@code null} closes the connection. */
        ScriptedTarget(BiFunction<String, List<String>, byte[]> script) throws IOException {
            Thread thread = new Thread(() -> serve(script), "scripted-target");
            thread.setDaemon(true);
            thread.start();
        }

        String endpoint() {
            return "127.0.0.1:" + server.getLocalPort();
        }

        @Override
        public void close() {
            try {
                server.close();
            } catch (IOException ignored) {
                // already closed
            }
        }

        /** Serves every connection in turn: a retried batch arrives on a session of its own. */
        private void serve(BiFunction<String, List<String>, byte[]> script) {
            while (!server.isClosed()) {
                try (Socket socket = server.accept()) {
                    RespCodec codec = new RespCodec(socket.getInputStream(), socket.getOutputStream());
                    while (true) {
                        RespValue value = codec.read();
                        if (!(value instanceof RespValue.Array array) || array.values().isEmpty())
                            break;
                        List<String> arguments = new ArrayList<>(array.values().size());
                        for (RespValue argument : array.values())
                            arguments.add(argument instanceof RespValue.Bulk bulk
                                    ? new String(bulk.value(), StandardCharsets.US_ASCII)
                                    : "");
                        commands.add(arguments);
                        byte[] reply = script.apply(arguments.get(0).toUpperCase(Locale.ROOT), arguments);
                        if (reply == null)
                            break;
                        socket.getOutputStream().write(reply);
                        socket.getOutputStream().flush();
                    }
                } catch (IOException | RuntimeException ended) {
                    // The session closed its connection; the next one is served afresh.
                }
            }
        }
    }
}
