package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.github.susongyan.redisops.worker.protocol.ReplicationReply;
import io.lettuce.core.LettuceFutures;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A diskless full sync from a real master (the disposable 6390), driven the way the runner drives
 * the session: the RDB is read up to its EOF marker, then the full sync's offset is acknowledged,
 * then commands are read. Redis 5 keeps every write that lands while the transfer runs off the
 * link until a REPLCONF ACK it takes - nothing is glued behind the marker, so the bound on what a
 * read may carry behind it ({@code RdbTransferReader.READ_BYTES}) is a defence this master does
 * not exercise. The master takes an ACK only once it has reaped the transfer's child - Redis 5
 * at its next cron tick, 6.0 and later also as an ACK arrives - so the one right behind the RDB
 * is dropped on Redis 5, and on 6.0 and later whenever it beats the child's exit. What the test
 * pins down is that the first command does not wait out the read timeout for the next one, and
 * that the sequence above gets the whole buffered burst, once, with no gap in the offsets.
 */
@EnabledIfEnvironmentVariable(named = "REDIS_SYNC_IT", matches = "true")
class SourceReplicationSessionDisklessTest {
    /** A dataset large enough that the burst below lands while the child still streams it. */
    private static final int KEYS = 4000, VALUE_BYTES = 600, BURST = 6000, BURST_VALUE_BYTES = 150;

    @Test
    void theWritesBufferedDuringTheTransferDoNotWaitOutAReadTimeoutBehindTheMarker() throws Exception {
        RedisClient client = RedisClient.create(RedisURI.create("redis://127.0.0.1:6390"));
        try (StatefulRedisConnection<String, String> control = client.connect()) {
            RedisCommands<String, String> redis = control.sync();
            String diskless = redis.configGet("repl-diskless-sync").get("repl-diskless-sync");
            String delay = redis.configGet("repl-diskless-sync-delay").get("repl-diskless-sync-delay");
            String pingPeriod = redis.configGet("repl-ping-slave-period").get("repl-ping-slave-period");
            String hz = redis.configGet("hz").get("hz");
            try {
                // No wait for further replicas, and no periodic PING on the link: what is read
                // below is exactly the burst. A cron tick every 500 ms. The master takes an
                // acknowledgement only once it has reaped the transfer's child, and drops the
                // ones before. Redis 5 reaps at its next cron tick, so there the tick spacing
                // decides how long the ACK sent right behind the RDB has to wait to be taken: at
                // the default hz of 10 the child is reaped 100 ms behind the fork, a point the RDB
                // read occasionally outlasts - that ACK is then taken at once, and the wait this
                // test pins down is gone. Redis 6.0 and later also reap as the ACK arrives, and
                // drop it when it beats the child's exit, as it often does here.
                redis.configSet("repl-diskless-sync", "yes");
                redis.configSet("repl-diskless-sync-delay", "0");
                redis.configSet("repl-ping-slave-period", "600");
                redis.configSet("hz", "2");
                redis.flushall();
                var random = new Random(40);
                for (int start = 0; start < KEYS; start += 500) {
                    Map<String, String> pairs = new HashMap<>();
                    for (int i = 0; i < 500; i++)
                        pairs.put("rdb:" + (start + i), randomValue(random, VALUE_BYTES));
                    redis.mset(pairs);
                }
                WorkerRedisConnectionProfile profile = new WorkerRedisConnectionProfile(1L,
                        WorkerClusterMode.STANDALONE, List.of("127.0.0.1:6390"), null, null, "NONE", null);
                try (SourceReplicationSession session = new SourceReplicationSession(profile,
                        Duration.ofSeconds(5))) {
                    // The fork starts at the master's next cron tick: without a timeout a master
                    // that never forks would hang the handshake forever.
                    session.readTimeout(Duration.ofSeconds(10));
                    ReplicationReply.FullResync full = (ReplicationReply.FullResync) session.start(profile, null, -1);
                    assertTrue(full.transfer().diskless(), "the source must offer an EOF-marked transfer");
                    assertEquals(-1, full.transfer().length());

                    // 6000 writes while the child streams the RDB. The RDB is read right behind
                    // them, without waiting for their replies: the master drops an acknowledgement
                    // that reaches it before the reap - at its next cron tick on Redis 5, at the
                    // acknowledgement itself on 6.0 and later, once the child has exited.
                    long started;
                    try (StatefulRedisConnection<String, String> writer = client.connect()) {
                        writer.setAutoFlushCommands(false);
                        List<RedisFuture<?>> replies = new ArrayList<>();
                        for (int i = 0; i < BURST; i++)
                            replies.add(writer.async().set("burst:" + i, "v".repeat(BURST_VALUE_BYTES)));
                        writer.flushCommands();

                        assertTrue(session.drainRdb(full) > 2_000_000, "the whole RDB up to the marker");
                        session.continueCommands(full.offset());
                        session.acknowledge(full.offset()); // the runner does this right behind the RDB
                        started = System.nanoTime();
                        assertTrue(LettuceFutures.awaitAll(Duration.ofSeconds(20),
                                replies.toArray(new RedisFuture[0])), "the master did not take the burst");
                    }
                    session.readTimeout(Duration.ofSeconds(1));
                    // The master takes an ACK only once it has reaped the transfer's child. On
                    // Redis 5 that is its next cron tick (100 ms at the default hz), so the one
                    // just sent, right behind the marker, is dropped; on 6.0 and later it is
                    // dropped when it beats the child's exit. Until a command comes the session
                    // acknowledges again every 100 ms, so the buffered writes follow the reap
                    // (500 ms behind the fork here) instead of waiting for the read timeout.
                    long heldMillis = -1;
                    long expected = full.offset() + 1; // command positions are one-based
                    int sets = 0, idles = 0;
                    while (sets < BURST) {
                        ReplicationCommand command;
                        try {
                            command = session.readCommand();
                        } catch (SocketTimeoutException idle) {
                            assertTrue(++idles <= 3, "the buffered writes did not arrive: " + sets + " of "
                                    + BURST + " read");
                            continue;
                        }
                        if (heldMillis < 0) {
                            heldMillis = (System.nanoTime() - started) / 1_000_000;
                            assertTrue(heldMillis < 800, "the writes behind the RDB were held for "
                                    + heldMillis + " ms, " + idles + " idle read(s) before the first command");
                        }
                        assertEquals(expected, command.startOffset(), command + " must follow without a gap");
                        expected = command.endOffset() + 1;
                        switch (command.name()) {
                            case "SET" -> sets++;
                            case "SELECT", "PING" -> {
                            }
                            default -> fail("unexpected command on the link: " + command.name());
                        }
                    }
                    assertEquals(masterOffset(redis) + 1, expected, "the link must end at master_repl_offset");
                    assertEquals(KEYS + BURST, redis.dbsize());
                }
            } finally {
                redis.configSet("repl-diskless-sync", diskless);
                redis.configSet("repl-diskless-sync-delay", delay);
                redis.configSet("repl-ping-slave-period", pingPeriod);
                redis.configSet("hz", hz);
            }
        } finally {
            client.shutdown();
        }
    }

    /** What the source propagated so far: the offset the command stream must end at. */
    private static long masterOffset(RedisCommands<String, String> source) {
        var matcher = Pattern.compile("^master_repl_offset:(.+)$", Pattern.MULTILINE)
                .matcher(source.info("replication"));
        assertTrue(matcher.find(), "master_repl_offset missing from INFO");
        return Long.parseLong(matcher.group(1).trim());
    }

    /** Incompressible: the RDB stays large enough for the transfer to take a while. */
    private static String randomValue(Random random, int length) {
        String alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        StringBuilder value = new StringBuilder(length);
        for (int i = 0; i < length; i++)
            value.append(alphabet.charAt(random.nextInt(alphabet.length())));
        return value.toString();
    }
}
