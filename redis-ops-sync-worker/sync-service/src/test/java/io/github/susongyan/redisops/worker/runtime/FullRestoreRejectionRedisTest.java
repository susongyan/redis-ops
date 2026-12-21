package io.github.susongyan.redisops.worker.runtime;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.susongyan.redisops.worker.protocol.TargetErrorClass;
import io.github.susongyan.redisops.worker.runtime.TargetCommandSession.RestoreRequest;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

/**
 * ADR-041 §2 against a real target: what a target older than 7.0 says about a payload that names
 * a newer RDB version is recorded verbatim, with the value it was said about, and the session
 * stays in step for the next batch. Disposable instances only (target 6391 below 7.0).
 */
@EnabledIfEnvironmentVariable(named = "REDIS_SYNC_IT", matches = "true")
class FullRestoreRejectionRedisTest {
    private static final LeaseGuard LEASE = new LeaseGuard(Duration.ZERO);

    static {
        LEASE.grant(Duration.ofMinutes(5));
    }
    private static final String BAD_PAYLOAD = "ERR DUMP payload version or checksum are wrong";

    @Test
    void aRealTargetsVerdictOnAPayloadIsRecordedAndTheSessionStaysInStep() throws Exception {
        RedisClient client = RedisClient.create("redis://127.0.0.1:6391");
        try (StatefulRedisConnection<String, String> connection = client.connect()) {
            RedisCommands<String, String> target = connection.sync();
            String version = infoField(target.info("server"), "redis_version");
            assumeTrue(Integer.parseInt(version.substring(0, version.indexOf('.'))) < 7,
                    "a target below 7.0 is needed, not " + version);
            target.flushall();
            WorkerRedisConnectionProfile profile = new WorkerRedisConnectionProfile(2L,
                    WorkerClusterMode.STANDALONE, List.of("127.0.0.1:6391"), null, null, "NONE", null);
            try (TargetCommandSession session = TargetCommandSession.clusterSlot(profile,
                    RedisEndpoint.parse("127.0.0.1:6391"), 9L, Duration.ofSeconds(2), Duration.ofSeconds(5), "c1",
                    0)) {
                FullRestoreRejectedException refused = assertThrows(FullRestoreRejectedException.class,
                        () -> session.restoreNodeBatch(List.of(request("dg:refused", 10)), LEASE));
                assertEquals("target rejected RESTORE with \"" + BAD_PAYLOAD + "\" (PERMANENT): RDB type 0 (string), "
                        + "14 payload bytes, footer RDB version 10, batch item 1 of 1; key=dg:refused",
                        refused.getMessage());
                assertEquals(BAD_PAYLOAD, refused.errorText());
                assertEquals(TargetErrorClass.PERMANENT, refused.errorClass());
                assertNull(target.get("dg:refused"));

                // The verdict was about the payload: the target's own dump of a value lands on the
                // same session right behind it.
                target.set("dg:source", "value");
                session.restoreNodeBatch(
                        List.of(new RestoreRequest("dg:restored".getBytes(StandardCharsets.US_ASCII), -1,
                                target.dump("dg:source"))),
                        LEASE);
                assertEquals("value", target.get("dg:restored"));
            }
        } finally {
            client.shutdown();
        }
    }

    private static String infoField(String info, String field) {
        var matcher = java.util.regex.Pattern.compile("^" + field + ":(.+)$", java.util.regex.Pattern.MULTILINE)
                .matcher(info);
        assertTrue(matcher.find(), field + " missing from INFO");
        return matcher.group(1).trim();
    }

    /** A request for {@code key} with a 14-byte DUMP payload of a string whose trailer names {@code rdbVersion}. */
    private static RestoreRequest request(String key, int rdbVersion) {
        byte[] payload = new byte[14];
        payload[0] = 0;
        payload[4] = (byte) rdbVersion;
        return new RestoreRequest(key.getBytes(StandardCharsets.US_ASCII), -1, payload);
    }
}
