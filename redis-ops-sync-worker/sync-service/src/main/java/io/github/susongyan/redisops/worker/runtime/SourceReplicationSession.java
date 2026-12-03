package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.*;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.function.LongConsumer;

public final class SourceReplicationSession implements AutoCloseable {
    private final Socket socket;
    private final PushbackInputStream input;
    private final OutputStream output;
    private final ReplicationHandshake handshake;
    private ReplicationCommandReader commands;

    public SourceReplicationSession(WorkerRedisConnectionProfile profile, Duration connectTimeout) throws IOException {
        this(profile, RedisEndpoint.parse(profile.seedEndpoints().get(0)), connectTimeout);
    }

    public SourceReplicationSession(WorkerRedisConnectionProfile profile, RedisEndpoint endpoint,
            Duration connectTimeout) throws IOException {
        socket = new Socket();
        socket.setKeepAlive(true);
        socket.setTcpNoDelay(true);
        socket.connect(new InetSocketAddress(endpoint.host(), endpoint.port()),
                Math.toIntExact(connectTimeout.toMillis()));
        input = new PushbackInputStream(new BufferedInputStream(socket.getInputStream(), 64 * 1024), 64 * 1024);
        output = new BufferedOutputStream(socket.getOutputStream(), 64 * 1024);
        handshake = new ReplicationHandshake(new RespCodec(input, output));
    }

    public ReplicationReply start(WorkerRedisConnectionProfile profile, String replicationId, long offset)
            throws IOException {
        return handshake.start(profile.username(), profile.password(), replicationId, offset);
    }

    public long spoolRdb(ReplicationReply.FullResync reply, EncryptedSpool spool) throws IOException {
        return spoolRdb(reply, spool, ignored -> {
        });
    }

    public long spoolRdb(ReplicationReply.FullResync reply, EncryptedSpool spool, LongConsumer progress)
            throws IOException {
        long bytes = spool.writeRdb(input, reply.transfer().length(), reply.transfer().eofMarker(), progress);
        CountingInputStream counting = new CountingInputStream(input);
        commands = new ReplicationCommandReader(new RespCodec(counting, output), counting, reply.offset());
        return bytes;
    }

    public void continueCommands(long initialOffset) {
        CountingInputStream counting = new CountingInputStream(input);
        commands = new ReplicationCommandReader(new RespCodec(counting, output), counting, initialOffset);
    }

    public ReplicationCommand readCommand() throws IOException {
        return readCommand(false);
    }
    public ReplicationCommand readCommand(boolean bounded) throws IOException {
        if (commands == null)
            throw new IllegalStateException("replication command stream has not started");
        try {
            return bounded ? commands.readBounded() : commands.read();
        } catch (SocketTimeoutException idle) {
            // An idle link still has to be acknowledged: the master drops replicas whose last
            // REPLCONF ACK is older than repl-timeout, and without replication traffic this
            // timeout is the only place that runs. The timeout is rethrown unchanged so the
            // runner keeps its idle handling (heartbeat, master refresh); a failed write escapes
            // as an IOException so the runner reconnects as on any read failure.
            handshake.acknowledge(commands.offset());
            throw idle;
        }
    }

    public void acknowledge(long offset) throws IOException {
        handshake.acknowledge(offset);
    }

    public void readTimeout(Duration timeout) throws IOException {
        socket.setSoTimeout(Math.toIntExact(timeout.toMillis()));
    }

    @Override
    public void close() {
        try {
            socket.close();
        } catch (IOException ignored) {
            // Best effort during shutdown.
        }
    }
}
