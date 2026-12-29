package io.github.susongyan.redisops.worker.protocol;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public final class ReplicationHandshake {
    private static final Runnable NOOP = () -> {
    };
    private final RespCodec codec;
    public ReplicationHandshake(RespCodec codec) {
        this.codec = codec;
    }

    public ReplicationReply start(String username, char[] password, String replicationId, long offset)
            throws IOException {
        return start(username, password, replicationId, offset, NOOP, NOOP);
    }

    /** Notify the caller before each wait, without exposing command arguments or server replies. */
    public ReplicationReply start(String username, char[] password, String replicationId, long offset,
            Runnable psyncSent, Runnable fullResyncReceived) throws IOException {
        authenticate(username, password);
        return negotiate(replicationId, offset, psyncSent, fullResyncReceived);
    }

    /** Inspect history on the very socket that will request the incremental stream. */
    public String replicationInfo(String username, char[] password) throws IOException {
        authenticate(username, password);
        codec.writeCommand("INFO", "replication");
        if (!(codec.read() instanceof RespValue.Bulk reply) || reply.value() == null)
            throw new RespProtocolException("INFO replication unavailable");
        return new String(reply.value(), StandardCharsets.US_ASCII);
    }

    public ReplicationReply.Continue resume(String replicationId, long nextByte, Runnable refused) throws IOException {
        ReplicationReply reply = negotiate(replicationId, nextByte, NOOP, () -> {
            refused.run();
            throw new RespProtocolException("source refused partial resynchronization");
        });
        return (ReplicationReply.Continue) reply;
    }

    private void authenticate(String username, char[] password) throws IOException {
        if (password != null) {
            byte[] encoded = encode(password);
            try {
                if (username == null || username.isBlank())
                    commandExpectOk(new byte[][]{ascii("AUTH"), encoded});
                else
                    commandExpectOk(new byte[][]{ascii("AUTH"), username.getBytes(StandardCharsets.UTF_8), encoded});
            } finally {
                Arrays.fill(encoded, (byte) 0);
            }
        }
    }

    private ReplicationReply negotiate(String replicationId, long offset, Runnable psyncSent,
            Runnable fullResyncReceived) throws IOException {
        commandExpect("PING", "PONG");
        commandExpectOk("REPLCONF", "listening-port", "0");
        commandExpectOk("REPLCONF", "capa", "eof", "capa", "psync2");
        codec.writeCommand("PSYNC", replicationId == null ? "?" : replicationId, Long.toString(offset));
        psyncSent.run();
        RespValue psyncReply = readPsyncReply();
        if (psyncReply instanceof RespValue.Error error && transientSourceCondition(error.value()))
            throw new TransientReplicationException("Redis error: " + error.value());
        String response = simple(psyncReply);
        if (response.startsWith("FULLRESYNC ")) {
            String[] parts = response.split(" ");
            if (parts.length != 3)
                throw new RespProtocolException("invalid FULLRESYNC response");
            long baseOffset = Long.parseLong(parts[2]);
            fullResyncReceived.run();
            return new ReplicationReply.FullResync(parts[1], baseOffset, readRdbHeader());
        }
        if (response.equals("CONTINUE") || response.matches("CONTINUE [^ ]+")) {
            String[] parts = response.split(" ");
            return new ReplicationReply.Continue(parts.length > 1 ? parts[1] : replicationId);
        }
        throw new RespProtocolException("unexpected PSYNC response: " + response);
    }

    public void acknowledge(long offset) throws IOException {
        codec.writeCommand("REPLCONF", "ACK", Long.toString(offset));
    }

    private ReplicationReply.RdbTransfer readRdbHeader() throws IOException {
        InputStream input = codec.input();
        // Masters emit '\n' keepalives while the full-sync RDB is being generated (non-diskless
        // BGSAVE can take minutes); skip them before expecting the bulk marker, as replicas do.
        int marker;
        int keepalives = 0;
        while ((marker = input.read()) == '\n')
            if (++keepalives > 100_000)
                throw new RespProtocolException("RDB bulk marker keepalive limit exceeded: " + keepalives);
        if (marker != '$')
            throw new RespProtocolException("RDB transfer does not start with bulk marker: "
                    + (marker < 0
                            ? "EOF"
                            : marker >= 32 && marker < 127
                                    ? "'" + (char) marker + "'"
                                    : "0x"
                                            + Integer.toHexString(marker)));
        String header = line(input);
        if (header.startsWith("EOF:")) {
            String markerValue = header.substring(4);
            if (markerValue.length() != 40)
                throw new RespProtocolException("invalid diskless EOF marker");
            return new ReplicationReply.RdbTransfer(-1, markerValue);
        }
        long length;
        try {
            length = Long.parseLong(header);
        } catch (NumberFormatException e) {
            throw new RespProtocolException("invalid RDB length", e);
        }
        if (length < 0)
            throw new RespProtocolException("invalid RDB length: " + length);
        return new ReplicationReply.RdbTransfer(length, null);
    }

    private void commandExpectOk(String... command) throws IOException {
        commandExpect(command, "OK");
    }

    private RespValue readPsyncReply() throws IOException {
        InputStream input = codec.input();
        if (!(input instanceof PushbackInputStream pushback))
            return codec.read();
        int marker;
        do {
            marker = pushback.read();
            if (marker < 0)
                throw new EOFException("PSYNC response ended");
        } while (marker == '\r' || marker == '\n');
        pushback.unread(marker);
        return codec.read();
    }
    private void commandExpectOk(byte[][] command) throws IOException {
        codec.writeCommand(command);
        String value = simple(codec.read());
        if (!"OK".equalsIgnoreCase(value))
            throw new RespProtocolException("AUTH failed: " + value);
    }
    private void commandExpect(String first, String expected) throws IOException {
        commandExpect(new String[]{first}, expected);
    }
    private void commandExpect(String[] command, String expected) throws IOException {
        codec.writeCommand(command);
        String value = simple(codec.read());
        if (!expected.equalsIgnoreCase(value))
            throw new RespProtocolException(command[0] + " failed: " + value);
    }
    /** -NOMASTERLINK/-LOADING are retryable per the official replica (fixed 1s reconnect); others are hard failures. */
    private static boolean transientSourceCondition(String value) {
        String code = value.split(" ", 2)[0];
        return "NOMASTERLINK".equals(code) || "LOADING".equals(code);
    }
    private static String simple(RespValue value) {
        if (value instanceof RespValue.Simple s)
            return s.value();
        if (value instanceof RespValue.Error e)
            throw new RespProtocolException("Redis error: " + e.value());
        throw new RespProtocolException("expected simple Redis response");
    }
    private static String line(InputStream input) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int previous = -1;
        while (true) {
            int current = input.read();
            if (current < 0)
                throw new EOFException("RDB header ended");
            if (previous == '\r' && current == '\n') {
                byte[] bytes = out.toByteArray();
                return new String(bytes, 0, bytes.length - 1, StandardCharsets.US_ASCII);
            }
            out.write(current);
            previous = current;
        }
    }

    private static byte[] encode(char[] value) {
        try {
            ByteBuffer encoded = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(value));
            byte[] result = new byte[encoded.remaining()];
            encoded.get(result);
            if (encoded.hasArray())
                Arrays.fill(encoded.array(), (byte) 0);
            return result;
        } catch (Exception error) {
            throw new RespProtocolException("cannot encode Redis password", error);
        }
    }

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }
}
