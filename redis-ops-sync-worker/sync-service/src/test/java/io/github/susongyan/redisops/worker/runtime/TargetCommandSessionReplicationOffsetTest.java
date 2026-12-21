package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RespValue;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code INFO replication} as the offset watermark reads it (ADR-043 §2): only a master that reports an
 * offset; and {@code TIME} as the source clock reads it (ADR-053).
 */
class TargetCommandSessionReplicationOffsetTest {
    private static final String LF = String.valueOf((char) 10);
    private static final String CRLF = String.valueOf((char) 13) + (char) 10;

    @Test
    void readsTheMasterOfAReplicationInfoReplyFromRedis5AndRedis7() {
        // The replies of the disposable 5.0.7 and 7.0.10 instances, section headers and all.
        String redis7 = String.join(CRLF, "# Replication", "role:master", "connected_slaves:1",
                "slave0:ip=127.0.0.1,port=11111,state=online,offset=1689,lag=0", "master_failover_state:no-failover",
                "master_replid:16f52ace4c45f0abf26614836413312553da1fc5",
                "master_replid2:0000000000000000000000000000000000000000", "master_repl_offset:1689",
                "second_repl_offset:-1", "repl_backlog_active:1", "repl_backlog_size:1048576",
                "repl_backlog_first_byte_offset:1", "repl_backlog_histlen:1689", "");
        String redis5 = String.join(CRLF, "# Replication", "role:master", "connected_slaves:0",
                "master_replid:a70a423661a31768b39ed9c744b916d513661a11",
                "master_replid2:0000000000000000000000000000000000000000", "master_repl_offset:0",
                "repl_backlog_active:0", "repl_backlog_size:1048576", "repl_backlog_first_byte_offset:0",
                "repl_backlog_histlen:0", "");

        assertEquals(
                new SourceOffsetWatermark.MasterOffset("16f52ace4c45f0abf26614836413312553da1fc5", 1689),
                TargetCommandSession.parseReplicationOffset(redis7).orElseThrow());
        assertEquals(new SourceOffsetWatermark.MasterOffset("a70a423661a31768b39ed9c744b916d513661a11", 0),
                TargetCommandSession.parseReplicationOffset(redis5).orElseThrow());
    }

    @Test
    void aReplicaReportsItsMastersIdButNoOffsetOfItsOwn() {
        String replica = String.join(LF, "role:slave", "master_host:127.0.0.1", "master_port:6390",
                "master_link_status:up", "master_last_io_seconds_ago:0", "master_sync_in_progress:0",
                "slave_repl_offset:1689", "slave_priority:100", "slave_read_only:1", "connected_slaves:0",
                "master_replid:16f52ace4c45f0abf26614836413312553da1fc5",
                "master_replid2:0000000000000000000000000000000000000000", "repl_backlog_active:0", "");

        assertTrue(TargetCommandSession.parseReplicationOffset(replica).isEmpty());
    }

    @Test
    void aReplyWithoutAnIdOrAReadableOffsetProvesNothing() {
        assertTrue(TargetCommandSession.parseReplicationOffset("").isEmpty());
        assertTrue(TargetCommandSession.parseReplicationOffset(lines("role:master")).isEmpty());
        assertTrue(TargetCommandSession
                .parseReplicationOffset(lines("role:master", "master_replid:abc", "master_repl_offset:x"))
                .isEmpty());
        assertTrue(TargetCommandSession
                .parseReplicationOffset(lines("role:master", "master_replid:abc", "master_repl_offset:-1"))
                .isEmpty());
        assertTrue(TargetCommandSession
                .parseReplicationOffset(lines("role:master", "master_replid:", "master_repl_offset:5"))
                .isEmpty());
        assertTrue(TargetCommandSession
                .parseReplicationOffset(lines("role:sentinel", "master_replid:abc", "master_repl_offset:5"))
                .isEmpty());
    }

    private static String lines(String... values) {
        return String.join(LF, values) + LF;
    }

    /** {@code TIME} as the source clock reads it (ADR-053): two bulk strings, seconds and microseconds. */
    @Test
    void readsTheWallClockOfATimeReply() {
        assertEquals(OptionalLong.of(1_700_000_000_123L),
                TargetCommandSession.parseSourceTime(time("1700000000", "123456")));
        assertEquals(OptionalLong.of(1_700_000_000_000L),
                TargetCommandSession.parseSourceTime(time("1700000000", "0")));
        // Microseconds are cut, not rounded: the reading is a late bound as it is.
        assertEquals(OptionalLong.of(1_700_000_000_000L),
                TargetCommandSession.parseSourceTime(time("1700000000", "999")));
    }

    @Test
    void aReplyThatIsNoTimeProvesNothing() {
        for (RespValue reply : List.of(
                new RespValue.Array(List.of(bulk("1700000000"), new RespValue.IntegerValue(123456))),
                new RespValue.Array(List.of(bulk("1700000000"))),
                new RespValue.Array(List.of(bulk("1700000000"), bulk("123456"), bulk("x"))),
                new RespValue.Array(List.of(bulk("1700000000"), bulk("1000000"))),
                new RespValue.Array(List.of(bulk("1700000000"), bulk("-1"))),
                new RespValue.Array(List.of(bulk("-1"), bulk("0"))),
                new RespValue.Array(List.of(bulk(""), bulk("0"))),
                new RespValue.Array(List.of(bulk("x"), bulk("0"))),
                new RespValue.Array(List.of(bulk("99999999999999999999"), bulk("0"))),
                new RespValue.Array(List.of(bulk("9223372036854775807"), bulk("0"))),
                new RespValue.Bulk("1700000000".getBytes(StandardCharsets.US_ASCII)),
                new RespValue.Simple("1700000000"),
                new RespValue.Error("NOPERM TIME is not allowed"),
                RespValue.NullValue.INSTANCE))
            assertTrue(TargetCommandSession.parseSourceTime(reply).isEmpty(), reply.toString());
    }

    private static RespValue time(String seconds, String micros) {
        return new RespValue.Array(List.of(bulk(seconds), bulk(micros)));
    }

    private static RespValue.Bulk bulk(String value) {
        return new RespValue.Bulk(value.getBytes(StandardCharsets.US_ASCII));
    }
}
