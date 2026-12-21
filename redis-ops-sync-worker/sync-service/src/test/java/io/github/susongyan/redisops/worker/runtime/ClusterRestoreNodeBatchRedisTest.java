package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;

import io.github.susongyan.redisops.worker.protocol.RespCodec;
import io.github.susongyan.redisops.worker.protocol.RespValue;
import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;
import io.github.susongyan.redisops.worker.runtime.TargetCommandSession.RestoreRequest;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Opt-in real-server test for the pipelined node batch of a Cluster target (ADR-040 §7: one
 * RESTORE pipeline per node, bounded by the lease guard, no fence on the slot); never FLUSHes
 * anything and only touches {@code node-batch-fixture:} keys of this run's task id. Requires
 * {@code SYNC_BATCH_TEST_CLUSTER_SLOT0} to point at a disposable Cluster's master for slot 0; the
 * fixture keys carry slot tags of that master's own range, so nothing is redirected.
 */
class ClusterRestoreNodeBatchRedisTest {
    private static final String ENDPOINT_ENV = "SYNC_BATCH_TEST_CLUSTER_SLOT0";
    private static final String CHANNEL = "fixture";
    /** DUMP of the string "hello" (RDB 9, valid checksum) used as payload for every fixture key. */
    private static final byte[] HELLO_DUMP = Base64.getDecoder().decode("AAVoZWxsbwkAs4COujGyQ7s=");
    private RedisEndpoint node;
    private WorkerRedisConnectionProfile profile;
    private LeaseGuard guard;
    private long taskId;
    /** Slots this test may use: the range of the master serving slot 0. */
    private int firstSlot;
    private int lastSlot;
    private final List<String> createdKeys = new ArrayList<>();

    @BeforeEach
    void setup() throws Exception {
        String endpoint = System.getenv(ENDPOINT_ENV);
        Assumptions.assumeTrue(endpoint != null && endpoint.startsWith("127.0.0.1:"));
        node = RedisEndpoint.parse(endpoint);
        profile = new WorkerRedisConnectionProfile(1, WorkerClusterMode.CLUSTER, List.of(endpoint), null, null,
                "NONE", null);
        taskId = Math.abs(UUID.randomUUID().getMostSignificantBits());
        guard = new LeaseGuard(Duration.ZERO);
        guard.grant(Duration.ofMinutes(2));
        // The range of the master behind the endpoint, read from the Cluster itself.
        RespValue slots = call("CLUSTER", "SLOTS");
        assertTrue(slots instanceof RespValue.Array, "CLUSTER SLOTS must answer an array");
        for (RespValue range : ((RespValue.Array) slots).values()) {
            var bounds = ((RespValue.Array) range).values();
            int start = (int) ((RespValue.IntegerValue) bounds.get(0)).value();
            int end = (int) ((RespValue.IntegerValue) bounds.get(1)).value();
            if (start <= 0 && 0 <= end) {
                firstSlot = start;
                lastSlot = end;
            }
        }
        Assumptions.assumeTrue(lastSlot >= firstSlot + 2, "the master for slot 0 must own at least three slots");
    }

    @AfterEach
    void cleanup() {
        // One DEL per key: fixture keys may span slots, and a Cluster DEL cannot.
        for (String key : createdKeys)
            try {
                call("DEL", key);
            } catch (Exception ignored) {
                // best effort cleanup of this run's fixture keys only
            }
    }

    /** Keys are hash-tagged with the per-slot tag so each genuinely lands in the wanted slot. */
    private String key(int slot, String suffix) {
        String key = "node-batch-fixture:{" + ClusterSlotKeyspace.tag(slot) + "}:" + taskId + ":" + suffix;
        createdKeys.add(key);
        return key;
    }

    private RestoreRequest request(int slot, String suffix) {
        return new RestoreRequest(key(slot, suffix).getBytes(StandardCharsets.US_ASCII), -1, HELLO_DUMP);
    }

    private TargetCommandSession session() throws IOException {
        return TargetCommandSession.clusterSlot(profile, node, taskId, Duration.ofSeconds(2), Duration.ofSeconds(10),
                CHANNEL, 0);
    }

    @Test
    void pipelinedNodeBatchAppliesEveryKeyOfTheBatch() throws Exception {
        int middle = firstSlot + (lastSlot - firstSlot) / 2;
        try (var target = session()) {
            target.restoreNodeBatch(List.of(request(firstSlot, "first"), request(middle, "middle"),
                    request(lastSlot, "last"), request(firstSlot, "again")), guard);
        }
        assertEquals("hello", value(call("GET", key(firstSlot, "first"))));
        assertEquals("hello", value(call("GET", key(middle, "middle"))));
        assertEquals("hello", value(call("GET", key(lastSlot, "last"))));
        assertEquals("hello", value(call("GET", key(firstSlot, "again"))));
    }

    @Test
    void largeNodeBatchStaysInSync() throws Exception {
        int span = lastSlot - firstSlot + 1;
        List<RestoreRequest> requests = new ArrayList<>();
        for (int i = 0; i < 200; i++)
            requests.add(request(firstSlot + i % span, "k" + i));
        requests.add(request(lastSlot, "last"));
        try (var target = session()) {
            target.restoreNodeBatch(requests, guard);
        }
        assertEquals("hello", value(call("GET", key(firstSlot, "k0"))));
        assertEquals("hello", value(call("GET", key(firstSlot + 199 % span, "k199"))));
        assertEquals("hello", value(call("GET", key(lastSlot, "last"))));
    }

    @Test
    void refusedRestoreReportsTheErrorAndKeepsTheConnectionUsable() throws Exception {
        byte[] garbage = "not-an-rdb-payload".getBytes(StandardCharsets.US_ASCII);
        try (var target = session()) {
            var refused = assertThrows(FullRestoreRejectedException.class, () -> target.restoreNodeBatch(
                    List.of(request(firstSlot, "good"), new RestoreRequest(key(firstSlot, "bad").getBytes(
                            StandardCharsets.US_ASCII), -1, garbage)),
                    guard));
            // The refusal names the value and the target's reply (ADR-041 §2), never the value. The
            // garbage is 18 bytes; a payload that long has a trailer, and its bytes 8 and 9 ('d',
            // 'b') read as version 25188.
            assertTrue(refused.getMessage().startsWith("target rejected RESTORE with \"ERR"), refused.getMessage());
            assertTrue(refused.getMessage().contains(": RDB type 110 (unknown), 18 payload bytes, footer RDB "
                    + "version 25188, batch item 2 of 2; key=" + key(firstSlot, "bad")), refused.getMessage());
            assertEquals(TargetErrorClass.PERMANENT, refused.errorClass());
            // Every reply of the flush was consumed: the same connection serves the next batch.
            target.restoreNodeBatch(List.of(request(firstSlot, "next")), guard);
        }
        assertEquals("hello", value(call("GET", key(firstSlot, "good"))));
        assertEquals("hello", value(call("GET", key(firstSlot, "next"))));
        assertNull(value(call("GET", key(firstSlot, "bad"))));
    }

    @Test
    void lostLeaseRefusesTheNodeBatchBeforeAnythingIsWritten() throws Exception {
        guard.revoke();
        try (var target = session()) {
            assertThrows(LeaseGuard.LeaseLostException.class,
                    () -> target.restoreNodeBatch(List.of(request(firstSlot, "never")), guard));
        }
        assertNull(value(call("GET", key(firstSlot, "never"))));
    }

    private RespValue call(String... args) throws Exception {
        try (var socket = new Socket(node.host(), node.port())) {
            socket.setSoTimeout(3000);
            var codec = new RespCodec(socket.getInputStream(), socket.getOutputStream());
            codec.writeCommand(args);
            return codec.read();
        }
    }

    private static String value(RespValue response) {
        return response == RespValue.NullValue.INSTANCE
                ? null
                : new String(((RespValue.Bulk) response).value(), StandardCharsets.UTF_8);
    }
}
