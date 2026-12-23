package io.github.susongyan.redisops.worker.runtime;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.github.susongyan.redisops.worker.protocol.ReplicationReply;
import io.github.susongyan.redisops.worker.protocol.RdbTransferReader;
import io.github.susongyan.redisops.worker.protocol.RespProtocolException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SourceReplicationSessionTest {
    private static final String REPLICATION_ID = "8f3a1c9d0b7e6a5f4c3d2b1a0f9e8d7c";

    @Test
    void freshFullSyncReportsSeparateWaitsAndOnlyTheFailingStageWithoutReplyData() throws Exception {
        String prefix = "SYNC_FULL_STAGE taskId=7 channel=slot-0 stage=";
        String setup = prefix + "PSYNC_SETUP elapsedMs=5 outcome=OK";
        String psync = prefix + "PSYNC_REPLY elapsedMs=30 outcome=";
        String rdb = prefix + "RDB_HEADER elapsedMs=180000 outcome=";
        String full = "\r\n+FULLRESYNC " + REPLICATION_ID + " 42\r\n\n\n";
        assertEquals(List.of(setup, psync + "OK", rdb + "OK"), fullSyncLog(full + "$3\r\nrdb", false));
        assertEquals(List.of(setup, psync + "FAILED"), fullSyncLog("-ERR private reply\r\n", true));
        assertEquals(List.of(setup, psync + "OK", rdb + "FAILED"), fullSyncLog(full + "$private\r\n", true));
    }

    private static List<String> fullSyncLog(String response, boolean fails) throws Exception {
        var logger = (Logger) LoggerFactory.getLogger(SourceReplicationSession.class);
        var messages = new ListAppender<ILoggingEvent>();
        messages.start();
        logger.addAppender(messages);
        try (var master = new ScriptedMaster();
                var profile = profile(master);
                var session = new SourceReplicationSession(profile, Duration.ofSeconds(5))) {
            master.answerPsyncWith(response, new byte[0]);
            session.readTimeout(Duration.ofSeconds(2));
            // Independent start/end timestamps for each stage, including three minutes of RDB generation.
            var times = List.of(0, 5, 10, 40, 50, 180_050).iterator();
            session.nanoTime = () -> TimeUnit.MILLISECONDS.toNanos(times.next());
            if (fails)
                assertThrows(RespProtocolException.class, () -> session.startFull(7, "slot-0"));
            else
                assertEquals(3, session.drainRdb(assertInstanceOf(ReplicationReply.FullResync.class,
                        session.startFull(7, "slot-0"))));
            assertEquals(List.of("PSYNC ? -1"), master.psyncsSoFar());
            return messages.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
        } finally {
            logger.detachAppender(messages);
            messages.stop();
        }
    }

    @Test
    void anExpiredLeaseStopsAcknowledgementsEvenWhenTheSafeOffsetAdvances() throws Exception {
        try (var master = new ScriptedMaster(); var session = connect(master, 4242)) {
            var clock = new AtomicLong();
            var lease = new LeaseGuard(clock::get, Duration.ZERO);
            lease.grant(Duration.ofSeconds(1));
            var applied = new AtomicLong(4242);
            session.acknowledgeUpTo(null, applied::get, lease);
            session.acknowledge(4242);
            assertEquals("REPLCONF ACK 4242", master.nextCommand(2000));
            clock.set(TimeUnit.SECONDS.toNanos(1));
            applied.incrementAndGet();
            assertThrows(LeaseGuard.LeaseLostException.class, () -> session.acknowledge(4243));
            assertNull(master.nextCommand(100));
        }
    }

    @Test
    void anIdleReadChecksTheLeaseAfterComputingTheHeartbeatOffset() throws Exception {
        try (var master = new ScriptedMaster(); var session = connect(master, 4242)) {
            var lease = new LeaseGuard(Duration.ZERO);
            lease.grant(Duration.ofMinutes(1));
            session.acknowledgeUpTo(null, () -> {
                lease.revoke();
                return 4242;
            }, lease);
            assertThrows(LeaseGuard.LeaseLostException.class, session::readCommand);
            assertNull(master.nextCommand(100));
        }
    }

    @Test
    void aRevokedLeaseStopsBothTheInitialDisklessAckAndTheFirstPoll() throws Exception {
        try (var master = new ScriptedMaster();
                var profile = profile(master);
                var session = new SourceReplicationSession(profile, Duration.ofSeconds(5))) {
            String marker = "0123456789abcdef0123456789abcdef01234567";
            master.answerPsyncWith("+FULLRESYNC " + REPLICATION_ID + " 4242\r\n",
                    ("$EOF:" + marker + "\r\nrdb" + marker).getBytes(StandardCharsets.US_ASCII));
            var lease = new LeaseGuard(Duration.ZERO);
            lease.grant(Duration.ofMinutes(1));
            session.acknowledgeUpTo(null, null, lease);
            session.readTimeout(Duration.ofSeconds(2));
            var full = (ReplicationReply.FullResync) session.start(profile, null, -1);
            assertEquals(3, session.drainRdb(full));
            session.continueCommands(full.offset());
            lease.revoke();
            assertThrows(LeaseGuard.LeaseLostException.class, () -> session.acknowledge(full.offset()));
            assertThrows(LeaseGuard.LeaseLostException.class, session::readCommand);
            assertNull(master.nextCommand(100));
        }
    }

    @Test
    void acknowledgesAnIdleLinkWithTheLastCompleteOffset() throws Exception {
        try (ScriptedMaster master = new ScriptedMaster()) {
            SourceReplicationSession session = connect(master, 4242);
            try {
                assertThrows(SocketTimeoutException.class, session::readCommand);
                assertEquals(List.of("REPLCONF ACK 4242"), master.commandsAfterHandshake());
            } finally {
                session.close();
            }
        }
    }

    @Test
    void idleAcknowledgementFollowsTheStreamOffsetAndNothingElseIsAcknowledged() throws Exception {
        try (ScriptedMaster master = new ScriptedMaster()) {
            SourceReplicationSession session = connect(master, 4242);
            try {
                master.sendCommand("SET", "a", "b");
                ReplicationCommand command = session.readCommand();
                assertEquals(4242 + 27, command.endOffset());
                assertTrue(master.commandsSoFar().isEmpty(), "per-command acknowledgements belong to the runner");

                assertThrows(SocketTimeoutException.class, session::readCommand);
                assertEquals(List.of("REPLCONF ACK " + (4242 + 27)), master.commandsAfterHandshake());
            } finally {
                session.close();
            }
        }
    }

    /**
     * Redis answers a PSYNC before the first byte of its backlog with FULLRESYNC - and a backlog is
     * created one byte past the offset a full resync was requested at, so a channel that consumed
     * nothing after its full sync gets this answer on every reconnect. When it names the id the
     * channel stopped at and starts at that very offset, nothing was written on the source since:
     * the RDB is drained and the command stream continues as if the source had answered CONTINUE.
     */
    @Test
    void aFullResyncStartingWhereTheChannelStoppedIsDrainedAndTheStreamContinues() throws Exception {
        byte[] rdb = new byte[300_000];
        for (int i = 0; i < rdb.length; i++)
            rdb[i] = (byte) (i % 251);
        try (ScriptedMaster master = new ScriptedMaster()) {
            master.answerPsyncWith("+FULLRESYNC " + REPLICATION_ID + " 1888801\r\n",
                    concat(("$" + rdb.length + "\r\n").getBytes(StandardCharsets.US_ASCII), rdb));
            WorkerRedisConnectionProfile profile = profile(master);
            SourceReplicationSession session = new SourceReplicationSession(profile, Duration.ofSeconds(5));
            try {
                ReplicationReply reply = session.start(profile, REPLICATION_ID, 1888801);
                ReplicationReply.FullResync full = (ReplicationReply.FullResync) reply;
                assertEquals(1888801, full.offset());
                assertEquals(rdb.length, full.transfer().length());
                assertTrue(SourceReplicationSession.startsAtOurOffset(full, REPLICATION_ID, 1888801));
                assertFalse(SourceReplicationSession.startsAtOurOffset(full, REPLICATION_ID, 1888800),
                        "the channel holds less than the source propagated");
                assertFalse(SourceReplicationSession.startsAtOurOffset(full, "0".repeat(40), 1888801),
                        "another replication id says nothing about the data");
                assertEquals(rdb.length, session.drainRdb(full));
                session.continueCommands(1888801);
                session.readTimeout(Duration.ofMillis(300));
                master.sendCommand("SET", "a", "b");
                assertEquals(1888801 + 27, session.readCommand().endOffset());
            } finally {
                session.close();
            }
        }
    }

    /**
     * Diskless full sync through the session with a master that glues a burst of commands far larger
     * than the session's push back buffer right behind the EOF marker - more than Redis itself ever
     * sends there, but the session does not rely on that. The RDB is drained to the last byte and
     * the command stream starts right behind the marker.
     */
    @Test
    void aDisklessRdbIsDrainedUpToTheMarkerHoweverMuchTheMasterWritesBehindIt() throws Exception {
        String marker = "0123456789abcdef0123456789abcdef01234567";
        byte[] rdb = new byte[300_000];
        for (int i = 0; i < rdb.length; i++)
            rdb[i] = (byte) (i % 251);
        byte[] frame = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n".getBytes(StandardCharsets.US_ASCII);
        int frames = 5 * RdbTransferReader.READ_BYTES / frame.length + 1;
        byte[] commands = new byte[frame.length * frames];
        for (int at = 0; at < commands.length; at += frame.length)
            System.arraycopy(frame, 0, commands, at, frame.length);
        try (ScriptedMaster master = new ScriptedMaster()) {
            master.answerPsyncWith("+FULLRESYNC " + REPLICATION_ID + " 1888801\r\n",
                    concat(("$EOF:" + marker + "\r\n").getBytes(StandardCharsets.US_ASCII), rdb,
                            marker.getBytes(StandardCharsets.US_ASCII), commands));
            WorkerRedisConnectionProfile profile = profile(master);
            SourceReplicationSession session = new SourceReplicationSession(profile, Duration.ofSeconds(5));
            try {
                session.readTimeout(Duration.ofSeconds(5));
                ReplicationReply.FullResync full = (ReplicationReply.FullResync) session.start(profile, null, -1);
                assertTrue(full.transfer().diskless());
                assertEquals(marker, full.transfer().eofMarker());
                assertEquals(rdb.length, session.drainRdb(full));
                session.continueCommands(1888801);
                long offset = 1888801;
                for (int i = 0; i < frames; i++) {
                    ReplicationCommand command = session.readCommand();
                    assertEquals(offset + 1, command.startOffset(), "command " + i);
                    assertEquals("SET", command.name());
                    offset = command.endOffset();
                }
                assertEquals(1888801 + commands.length, offset);
            } finally {
                session.close();
            }
        }
    }

    /**
     * A continuation whose PSYNC is answered FULLRESYNC past the channel's offset, under its id: the
     * write the source took behind that offset sits in the backlog, one byte past it. The session
     * opens a second link and PSYNCs for that byte; the answer is a partial resync it continues from,
     * with the command stream starting right behind the channel's offset.
     */
    @Test
    void aFullResyncAnswerPastOurOffsetIsFollowedByAPsyncForTheNextByte() throws Exception {
        byte[] rdb = new byte[8];
        try (ScriptedMaster master = new ScriptedMaster()) {
            master.answerPsyncWith("+FULLRESYNC " + REPLICATION_ID + " 1888828\r\n",
                    concat(("$" + rdb.length + "\r\n").getBytes(StandardCharsets.US_ASCII), rdb));
            // The second link answers the PSYNC for the next byte with a partial resync (the default).
            WorkerRedisConnectionProfile profile = profile(master);
            SourceReplicationSession session = new SourceReplicationSession(profile, Duration.ofSeconds(5));
            try {
                ReplicationReply reply = session.startContinuation(REPLICATION_ID, 1888801);
                assertEquals(new ReplicationReply.Continue(REPLICATION_ID), reply);
                session.continueCommands(1888801);
                master.sendCommand("SET", "a", "b");
                ReplicationCommand command = session.readCommand();
                assertEquals(1888802, command.startOffset());
                assertEquals(1888828, command.endOffset());
                assertEquals(List.of("PSYNC " + REPLICATION_ID + " 1888801", "PSYNC " + REPLICATION_ID + " 1888802"),
                        master.psyncsSoFar());
            } finally {
                session.close();
            }
        }
    }

    /**
     * The retry is for the same id only. A FULLRESYNC under another replication id says nothing
     * about the data; it is returned after the first link, for the caller to block on.
     */
    @Test
    void aFullResyncWithAnotherReplicationIdIsNotRetried() throws Exception {
        try (ScriptedMaster master = new ScriptedMaster()) {
            master.answerPsyncWith("+FULLRESYNC " + "0".repeat(40) + " 1888828\r\n",
                    "$0\r\n".getBytes(StandardCharsets.US_ASCII));
            WorkerRedisConnectionProfile profile = profile(master);
            SourceReplicationSession session = new SourceReplicationSession(profile, Duration.ofSeconds(5));
            try {
                ReplicationReply reply = session.startContinuation(REPLICATION_ID, 1888801);
                assertInstanceOf(ReplicationReply.FullResync.class, reply);
                assertEquals("0".repeat(40), ((ReplicationReply.FullResync) reply).replicationId());
                assertEquals(List.of("PSYNC " + REPLICATION_ID + " 1888801"), master.psyncsSoFar());
            } finally {
                session.close();
            }
        }
    }

    /**
     * The retries stop at {@code CONTINUATION_LINKS} links: a source that keeps answering FULLRESYNC
     * past the offset (backlog rebuilt or shrunk, a ping period short enough to land in the window
     * every time) has the last answer returned, and the caller blocks on it as before.
     */
    @Test
    void aFullResyncAnswerPastOurOffsetIsRetriedOnAtMostThreeLinks() throws Exception {
        try (ScriptedMaster master = new ScriptedMaster()) {
            String full = "+FULLRESYNC " + REPLICATION_ID + " 1888842\r\n";
            for (int link = 0; link < 5; link++)
                master.answerPsyncWith(full, ("$0\r\n").getBytes(StandardCharsets.US_ASCII));
            WorkerRedisConnectionProfile profile = profile(master);
            SourceReplicationSession session = new SourceReplicationSession(profile, Duration.ofSeconds(5));
            try {
                ReplicationReply reply = session.startContinuation(REPLICATION_ID, 1888801);
                assertInstanceOf(ReplicationReply.FullResync.class, reply);
                assertEquals(1888842, ((ReplicationReply.FullResync) reply).offset());
                assertEquals(List.of("PSYNC " + REPLICATION_ID + " 1888801", "PSYNC " + REPLICATION_ID + " 1888802",
                        "PSYNC " + REPLICATION_ID + " 1888802"), master.psyncsSoFar());
            } finally {
                session.close();
            }
        }
    }

    /**
     * Behind a diskless RDB the master takes an acknowledgement only once it has reaped the
     * transfer's child, at its next cron tick: the first ACK, sent right behind the RDB, is ignored
     * and the stream starts at a later one. While nothing has come the session acknowledges again
     * at a short interval, so the first command does not wait out the read timeout as it used to.
     */
    @Test
    void behindADisklessRdbTheFirstCommandDoesNotWaitOutTheReadTimeout() throws Exception {
        String marker = "0123456789abcdef0123456789abcdef01234567";
        byte[] rdb = new byte[300_000];
        for (int i = 0; i < rdb.length; i++)
            rdb[i] = (byte) (i % 251);
        byte[] set = "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n".getBytes(StandardCharsets.US_ASCII);
        try (ScriptedMaster master = new ScriptedMaster()) {
            // The master holds its command back until the link has carried three ACKs.
            master.answerPsyncWith("+FULLRESYNC " + REPLICATION_ID + " 1888801\r\n",
                    concat(("$EOF:" + marker + "\r\n").getBytes(StandardCharsets.US_ASCII), rdb,
                            marker.getBytes(StandardCharsets.US_ASCII)),
                    set, 3);
            WorkerRedisConnectionProfile profile = profile(master);
            SourceReplicationSession session = new SourceReplicationSession(profile, Duration.ofSeconds(5));
            try {
                session.readTimeout(Duration.ofSeconds(5));
                ReplicationReply.FullResync full = (ReplicationReply.FullResync) session.start(profile, null, -1);
                assertEquals(rdb.length, session.drainRdb(full));
                session.continueCommands(1888801);
                session.readTimeout(Duration.ofSeconds(1));
                session.acknowledge(1888801); // the runner's, right behind the RDB: ignored
                long started = System.nanoTime();
                assertEquals(1888828, session.readCommand().endOffset());
                long waitedMillis = (System.nanoTime() - started) / 1_000_000;
                assertTrue(waitedMillis < 700, "the first command waited " + waitedMillis + " ms");
                assertEquals(3, master.acksSoFar(3), "one ACK by the runner, then one per poll");
            } finally {
                session.close();
            }
        }
    }

    /**
     * The polls only shorten how often the link is acknowledged; how long a read may block is still
     * the caller's read timeout, and every poll acknowledges as an idle read does.
     */
    @Test
    void behindADisklessRdbTheReadTimeoutStillBoundsTheWait() throws Exception {
        String marker = "0123456789abcdef0123456789abcdef01234567";
        try (ScriptedMaster master = new ScriptedMaster()) {
            master.answerPsyncWith("+FULLRESYNC " + REPLICATION_ID + " 1888801\r\n",
                    ("$EOF:" + marker + "\r\n" + marker).getBytes(StandardCharsets.US_ASCII),
                    new byte[0], 1_000); // a master that never takes the ACK
            WorkerRedisConnectionProfile profile = profile(master);
            SourceReplicationSession session = new SourceReplicationSession(profile, Duration.ofSeconds(5));
            try {
                session.readTimeout(Duration.ofSeconds(5));
                ReplicationReply.FullResync full = (ReplicationReply.FullResync) session.start(profile, null, -1);
                assertEquals(0, session.drainRdb(full));
                session.continueCommands(1888801);
                session.readTimeout(Duration.ofMillis(400));
                long started = System.nanoTime();
                assertThrows(SocketTimeoutException.class, session::readCommand);
                long waitedMillis = (System.nanoTime() - started) / 1_000_000;
                assertTrue(waitedMillis >= 380, "the read gave up after " + waitedMillis + " ms");
                assertTrue(waitedMillis < 900, "the read lasted " + waitedMillis + " ms");
                int acks = master.acksSoFar(3);
                assertTrue(acks >= 3, "each poll acknowledges: " + acks);
            } finally {
                session.close();
            }
        }
    }

    /**
     * Once a command has come the master has taken an acknowledgement: reads go back to the
     * caller's timeout, acknowledged once per idle read as on any link.
     */
    @Test
    void behindADisklessRdbThePollingStopsAtTheFirstCommand() throws Exception {
        String marker = "0123456789abcdef0123456789abcdef01234567";
        byte[] set = "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n".getBytes(StandardCharsets.US_ASCII);
        try (ScriptedMaster master = new ScriptedMaster()) {
            master.answerPsyncWith("+FULLRESYNC " + REPLICATION_ID + " 1888801\r\n",
                    ("$EOF:" + marker + "\r\n" + marker).getBytes(StandardCharsets.US_ASCII), set, 1);
            WorkerRedisConnectionProfile profile = profile(master);
            SourceReplicationSession session = new SourceReplicationSession(profile, Duration.ofSeconds(5));
            try {
                session.readTimeout(Duration.ofSeconds(5));
                ReplicationReply.FullResync full = (ReplicationReply.FullResync) session.start(profile, null, -1);
                assertEquals(0, session.drainRdb(full));
                session.continueCommands(1888801);
                session.readTimeout(Duration.ofMillis(300));
                assertEquals(1888828, session.readCommand().endOffset());
                assertEquals(1, master.acksSoFar(1));

                long started = System.nanoTime();
                assertThrows(SocketTimeoutException.class, session::readCommand);
                long waitedMillis = (System.nanoTime() - started) / 1_000_000;
                assertTrue(waitedMillis >= 280, "the idle read lasted " + waitedMillis + " ms");
                assertEquals(2, master.acksSoFar(2), "one ACK for the idle read, none per poll");
            } finally {
                session.close();
            }
        }
    }

    /**
     * Group commit (ADR-048 §2): the spool is fdatasync-ed by batches, and an acknowledgement to the
     * source passes no record that is neither on disk in it nor applied on the target - whichever is
     * further. What is merely read goes unacknowledged; the same end goes out once, then again as a
     * heartbeat.
     */
    @Test
    void anAcknowledgementPassesNoRecordThatIsNeitherOnDiskNorApplied(@TempDir Path directory) throws Exception {
        try (ScriptedMaster master = new ScriptedMaster();
                EncryptedSpool spool = new EncryptedSpool(directory, 1, null, null, SpoolEncryption.NONE,
                        1024 * 1024, 16L * 1024 * 1024)) {
            spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE); // durable by the batch rule only
            spool.prepare();
            SourceReplicationSession session = connect(master, 4242);
            long[] clock = {System.nanoTime()};
            session.nanoTime = () -> clock[0];
            // Nothing applied yet, as behind a fresh full sync while its RDB is being imported.
            AtomicLong applied = new AtomicLong(-1);
            session.acknowledgeUpTo(spool, applied::get);
            try {
                long first = stream(master, session, spool);
                long perRecord = Files.size(spool.directory().resolve("commands-00000000.pseg")) - 4;
                spool.fsyncPolicy(Integer.MAX_VALUE, 4 * perRecord); // every fourth record is a batch
                session.acknowledge(first);
                assertEquals("REPLCONF ACK 4242", master.nextCommand(2000),
                        "nothing is on disk or applied: only the base of the stream goes out");
                long second = stream(master, session, spool);
                session.acknowledge(second);
                assertNull(master.nextCommand(200), "a record that was read is not thereby acknowledged");
                applied.set(second);
                session.acknowledge(second);
                assertEquals("REPLCONF ACK " + second, master.nextCommand(2000),
                        "the target's progress is what may go out while the disk is behind");
                session.acknowledge(stream(master, session, spool));
                assertNull(master.nextCommand(200));
                // The idle link is acknowledged no further either, or the source would drop it.
                assertThrows(SocketTimeoutException.class, session::readCommand);
                assertEquals("REPLCONF ACK " + second, master.nextCommand(2000));
                assertNull(master.nextCommand(200));

                long fourth = stream(master, session, spool);
                spool.flushDurable();
                session.acknowledge(fourth);
                assertEquals("REPLCONF ACK " + fourth, master.nextCommand(2000), "the batch is on disk");
                long fifth = stream(master, session, spool);
                session.acknowledge(fifth);
                assertNull(master.nextCommand(200), "the fifth is in the page cache only");
                applied.set(fifth - 1);
                session.acknowledge(fifth);
                assertEquals("REPLCONF ACK " + (fifth - 1), master.nextCommand(2000),
                        "the target's progress is acknowledged although the disk is behind it");
                // Nothing new: unsent within the heartbeat, sent again past it.
                session.acknowledge(fifth + 1);
                assertNull(master.nextCommand(200));
                clock[0] += TimeUnit.MILLISECONDS.toNanos(1100);
                session.acknowledge(fifth + 1);
                assertEquals("REPLCONF ACK " + (fifth - 1), master.nextCommand(2000));
            } finally {
                session.close();
            }
        }
    }

    @Test
    void idleReaderGetsPromptSafeProgressFromEitherProducer(@TempDir Path directory) throws Exception {
        try (var master = new ScriptedMaster();
                var spool = new EncryptedSpool(directory, 1, null, null, SpoolEncryption.NONE, 1024, 16384);
                var session = connect(master, 100)) {
            var meters = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
            var lease = new LeaseGuard(Duration.ZERO);
            lease.grant(Duration.ofMinutes(1));
            var applied = new AtomicLong(100);
            spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE);
            spool.onDurable(session::progressChanged);
            spool.prepare();
            session.acknowledgeUpTo(spool, applied::get, lease);
            var metrics = new SyncFlowMetrics(meters);
            session.startAckSender(metrics);
            assertEquals("REPLCONF ACK 100", master.nextCommand(2000));
            long first = stream(master, session, spool);
            session.published(first);
            assertNull(master.nextCommand(50));
            applied.set(first);
            session.progressChanged();
            assertEquals("REPLCONF ACK " + first, master.nextCommand(500));
            long second = stream(master, session, spool);
            spool.flushDurable();
            assertNull(master.nextCommand(50), "flush cannot pass the reader's published boundary");
            session.published(second);
            assertEquals("REPLCONF ACK " + second, master.nextCommand(500));
            long third = stream(master, session, spool);
            session.published(third);
            spool.flushDurable();
            assertEquals("REPLCONF ACK " + third, master.nextCommand(500));
            assertEquals(0, session.pendingAckBytes());
            long fourth = stream(master, session, spool);
            session.published(fourth);
            lease.revoke();
            applied.set(fourth);
            session.progressChanged();
            assertNull(master.nextCommand(250));
            assertEquals(third, session.lastAckOffset());
            assertEquals(4, metrics.ackSend.count());
            assertEquals(1, metrics.ackFailures.count());
        }
    }

    @Test
    void reconnectReadsAfterReceivedButOnlyAcknowledgesSafeOffsets(@TempDir Path directory) throws Exception {
        try (var master = new ScriptedMaster();
                var profile = profile(master);
                var spool = new EncryptedSpool(directory, 1, null, null, SpoolEncryption.NONE, 1024, 16384);
                var session = new SourceReplicationSession(profile, Duration.ofSeconds(5))) {
            spool.fsyncPolicy(Integer.MAX_VALUE, Long.MAX_VALUE);
            spool.prepare();
            var applied = new AtomicLong(100);
            spool.append(new ReplicationCommand("SET", List.of("SET".getBytes(StandardCharsets.US_ASCII),
                    new byte[1], new byte[73]), 101, 200));
            var lease = new LeaseGuard(Duration.ZERO);
            lease.grant(Duration.ofMinutes(1));
            session.acknowledgeUpTo(spool, applied::get, lease);
            session.readTimeout(Duration.ofSeconds(2));
            assertInstanceOf(ReplicationReply.Continue.class, session.startContinuation(REPLICATION_ID, 200));
            session.startCommands(200, applied.get());
            session.readTimeout(Duration.ofMillis(300));

            // The old link left offsets 101..200 in memory or in an unflushed segment.
            assertThrows(SocketTimeoutException.class, session::readCommand);
            assertEquals("REPLCONF ACK 100", master.nextCommand(2000));
            long end = stream(master, session, spool);
            assertEquals(227, end);
            applied.set(200);
            session.acknowledge(end);
            assertEquals("REPLCONF ACK 200", master.nextCommand(2000));
            spool.flushDurable();
            session.acknowledge(end);
            assertEquals("REPLCONF ACK 227", master.nextCommand(2000));
        }
    }

    @Test
    void enforcesConfiguredFrameLimitsEvenOnUnboundedReadCommandCall() throws Exception {
        try (ScriptedMaster master = new ScriptedMaster()) {
            WorkerRedisConnectionProfile profile = profile(master);
            SourceReplicationSession session = new SourceReplicationSession(profile, Duration.ofSeconds(5));
            session.configureFrameLimits(48, 64);
            session.readTimeout(Duration.ofSeconds(2));
            try {
                assertEquals(new ReplicationReply.Continue(REPLICATION_ID),
                        session.start(profile, REPLICATION_ID, 4242));
                session.continueCommands(4242);
                master.sendCommand("SET", "secret-key", "x".repeat(80));
                // Calling readCommand() (v1/v2 path, without bounded=true) still enforces configureFrameLimits!
                var error = assertThrows(io.github.susongyan.redisops.worker.protocol.RespProtocolException.class,
                        session::readCommand);
                assertTrue(error.getMessage().startsWith("REPLICATION_FRAME_LIMIT:"), error.getMessage());
                assertTrue(error.getMessage().contains("command=SET"), error.getMessage());
                assertTrue(error.getMessage().contains("offset=4243"), error.getMessage());
                assertFalse(error.getMessage().contains("secret-key"), error.getMessage());
            } finally {
                session.close();
            }
        }
    }

    /** One command off the link into the spool, as the runner does; its end offset. */
    private static long stream(ScriptedMaster master, SourceReplicationSession session, EncryptedSpool spool)
            throws IOException {
        master.sendCommand("SET", "k", "v");
        ReplicationCommand command = session.readCommand();
        spool.append(command);
        return command.endOffset();
    }

    private static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream all = new ByteArrayOutputStream();
        for (byte[] part : parts)
            all.writeBytes(part);
        return all.toByteArray();
    }

    private static WorkerRedisConnectionProfile profile(ScriptedMaster master) {
        return new WorkerRedisConnectionProfile(1L, WorkerClusterMode.STANDALONE,
                List.of("127.0.0.1:" + master.port()), null, null, "NONE", null);
    }

    private static SourceReplicationSession connect(ScriptedMaster master, long offset) throws IOException {
        WorkerRedisConnectionProfile profile = profile(master);
        SourceReplicationSession session = new SourceReplicationSession(profile, Duration.ofSeconds(5));
        session.readTimeout(Duration.ofMillis(300));
        assertEquals(new ReplicationReply.Continue(REPLICATION_ID), session.start(profile, REPLICATION_ID, offset));
        session.continueCommands(offset);
        return session;
    }

    /**
     * Scripted replication master: answers the handshake with a partial resync, then records
     * whatever the replica sends. Replication commands can be pushed with {@link #sendCommand}.
     * Serves the links a replica opens one after another: each PSYNC is answered from
     * {@link #psyncReplies} in order (then with the last one queued), so a test can script a
     * FULLRESYNC on the first link and a CONTINUE on the next.
     */
    private static final class ScriptedMaster implements AutoCloseable {
        private final ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        private final BlockingQueue<String> received = new LinkedBlockingQueue<>();
        private final BlockingQueue<PsyncAnswer> psyncReplies = new LinkedBlockingQueue<>();
        private final List<String> psyncRequests = java.util.Collections.synchronizedList(new ArrayList<>());
        private final AtomicInteger acks = new AtomicInteger();
        private final Thread thread;
        private volatile Socket accepted;
        private volatile OutputStream out;

        private record PsyncAnswer(String reply, byte[] behind, byte[] held, int acksBeforeHeld) {
        }

        ScriptedMaster() throws IOException {
            thread = new Thread(this::serve, "scripted-replication-master");
            thread.setDaemon(true);
            thread.start();
        }

        int port() {
            return server.getLocalPort();
        }

        /** Queues an answer for the next PSYNC: {@code reply}, then {@code behind} right behind it. */
        void answerPsyncWith(String reply, byte[] behind) {
            answerPsyncWith(reply, behind, new byte[0], 0);
        }

        /**
         * As above, and keeps {@code held} back until the link has carried {@code acksBeforeHeld}
         * REPLCONF ACKs: behind a diskless RDB a master takes an ACK only once it has reaped the
         * transfer's child, so the first ones go unanswered.
         */
        void answerPsyncWith(String reply, byte[] behind, byte[] held, int acksBeforeHeld) {
            psyncReplies.add(new PsyncAnswer(reply, behind, held, acksBeforeHeld));
        }

        void sendCommand(String... arguments) throws IOException {
            ByteArrayOutputStream frame = new ByteArrayOutputStream();
            frame.write(("*" + arguments.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
            for (String argument : arguments) {
                byte[] bytes = argument.getBytes(StandardCharsets.UTF_8);
                frame.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
                frame.write(bytes);
                frame.write("\r\n".getBytes(StandardCharsets.US_ASCII));
            }
            out.write(frame.toByteArray());
            out.flush();
        }

        List<String> commandsSoFar() {
            return new ArrayList<>(received);
        }

        /** The next command off the link, or null if none came within the time. */
        String nextCommand(long timeoutMillis) throws InterruptedException {
            return received.poll(timeoutMillis, TimeUnit.MILLISECONDS);
        }

        /** Everything the replica sent after the handshake; waits up to 2s for the first one. */
        List<String> commandsAfterHandshake() throws InterruptedException {
            List<String> result = new ArrayList<>();
            String first = received.poll(2, TimeUnit.SECONDS);
            if (first == null)
                return result;
            result.add(first);
            String next;
            while ((next = received.poll(200, TimeUnit.MILLISECONDS)) != null)
                result.add(next);
            return result;
        }

        /** The links the replica has opened so far, each as the PSYNC it asked with. */
        List<String> psyncsSoFar() {
            return new ArrayList<>(psyncRequests);
        }

        /** The REPLCONF ACKs carried so far, waiting up to 2s for the given count. */
        int acksSoFar(int atLeast) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (acks.get() < atLeast && System.nanoTime() < deadline)
                Thread.sleep(10);
            return acks.get();
        }

        private void serve() {
            try {
                while (true) {
                    accepted = server.accept();
                    serveLink(accepted);
                }
            } catch (IOException closed) {
                // The server socket closed: the test ended.
            }
        }

        private void serveLink(Socket link) {
            byte[] held = new byte[0];
            int acksBeforeHeld = 0;
            try {
                InputStream in = link.getInputStream();
                out = link.getOutputStream();
                String command;
                while ((command = readCommand(in)) != null) {
                    if (command.startsWith("PING"))
                        reply("+PONG\r\n");
                    else if (command.startsWith("REPLCONF listening-port")
                            || command.startsWith("REPLCONF capa"))
                        reply("+OK\r\n");
                    else if (command.startsWith("PSYNC")) {
                        psyncRequests.add(command);
                        PsyncAnswer answer = psyncReplies.poll();
                        if (answer == null)
                            answer = new PsyncAnswer("+CONTINUE " + REPLICATION_ID + "\r\n", new byte[0],
                                    new byte[0], 0);
                        reply(answer.reply());
                        if (answer.behind().length > 0) {
                            out.write(answer.behind());
                            out.flush();
                        }
                        held = answer.held();
                        acksBeforeHeld = answer.acksBeforeHeld();
                    } else {
                        received.add(command); // REPLCONF ACK: a master never answers these on the link
                        if (command.startsWith("REPLCONF ACK")) {
                            acks.incrementAndGet();
                            if (held.length > 0 && --acksBeforeHeld <= 0) {
                                out.write(held);
                                out.flush();
                                held = new byte[0];
                            }
                        }
                    }
                }
            } catch (IOException closed) {
                // The replica closed the link; the next one is accepted by serve().
            }
        }

        private void reply(String value) throws IOException {
            out.write(value.getBytes(StandardCharsets.US_ASCII));
            out.flush();
        }

        @Override
        public void close() throws IOException {
            server.close();
            Socket socket = accepted;
            if (socket != null)
                socket.close();
        }
    }

    /** Reads one RESP command (array of bulk strings); null at end of stream. */
    private static String readCommand(InputStream in) throws IOException {
        String header = line(in);
        if (header == null)
            return null;
        if (!header.startsWith("*"))
            throw new IOException("unexpected replica frame: " + header);
        int count = Integer.parseInt(header.substring(1));
        List<String> arguments = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String bulk = line(in);
            if (bulk == null || !bulk.startsWith("$"))
                throw new IOException("unexpected replica argument: " + bulk);
            byte[] bytes = in.readNBytes(Integer.parseInt(bulk.substring(1)));
            in.readNBytes(2);
            arguments.add(new String(bytes, StandardCharsets.UTF_8));
        }
        return String.join(" ", arguments);
    }

    /** One CRLF-terminated line without the terminator; null at end of stream. */
    private static String line(InputStream in) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int current;
        while ((current = in.read()) >= 0) {
            if (current == '\n') {
                byte[] bytes = buffer.toByteArray();
                int length = bytes.length > 0 && bytes[bytes.length - 1] == '\r' ? bytes.length - 1 : bytes.length;
                return new String(bytes, 0, length, StandardCharsets.US_ASCII);
            }
            buffer.write(current);
        }
        return null;
    }
}
