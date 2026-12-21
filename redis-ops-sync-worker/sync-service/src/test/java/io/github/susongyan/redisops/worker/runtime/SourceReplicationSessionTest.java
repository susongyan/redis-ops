package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.ReplicationCommand;
import io.github.susongyan.redisops.worker.protocol.ReplicationReply;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SourceReplicationSessionTest {
    private static final String REPLICATION_ID = "8f3a1c9d0b7e6a5f4c3d2b1a0f9e8d7c";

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
     */
    private static final class ScriptedMaster implements AutoCloseable {
        private final ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        private final BlockingQueue<String> received = new LinkedBlockingQueue<>();
        private final Thread thread;
        private volatile Socket accepted;
        private volatile OutputStream out;
        private volatile String psyncReply = "+CONTINUE " + REPLICATION_ID + "\r\n";
        private volatile byte[] afterPsyncReply = new byte[0];

        ScriptedMaster() throws IOException {
            thread = new Thread(this::serve, "scripted-replication-master");
            thread.setDaemon(true);
            thread.start();
        }

        int port() {
            return server.getLocalPort();
        }

        /** Answers the next PSYNC with {@code reply} and sends {@code followUp} right behind it. */
        void answerPsyncWith(String reply, byte[] followUp) {
            psyncReply = reply;
            afterPsyncReply = followUp;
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

        private void serve() {
            try {
                accepted = server.accept();
                InputStream in = accepted.getInputStream();
                out = accepted.getOutputStream();
                String command;
                while ((command = readCommand(in)) != null) {
                    if (command.startsWith("PING"))
                        reply("+PONG\r\n");
                    else if (command.startsWith("REPLCONF listening-port")
                            || command.startsWith("REPLCONF capa"))
                        reply("+OK\r\n");
                    else if (command.startsWith("PSYNC")) {
                        reply(psyncReply);
                        if (afterPsyncReply.length > 0) {
                            out.write(afterPsyncReply);
                            out.flush();
                        }
                    } else
                        received.add(command); // REPLCONF ACK: a master never answers these on the link
                }
            } catch (IOException closed) {
                // The replica closed the link or the test ended.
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
