package io.github.susongyan.redisops.worker.runtime;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A target Redis seen through a test proxy. Every connection is relayed command by command (the
 * worker only sends RESP arrays of bulk strings), so a chosen number of {@code EVAL} commands
 * can be answered by the proxy itself with a canned RESP error — the way a Cluster answers
 * {@code CLUSTERDOWN} while it regroups — without reaching the target. Everything else passes
 * untouched, replies included, so a refused session sees exactly one error and stays in step.
 */
final class TargetRejectingProxy implements AutoCloseable {
    private final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    private final int upstreamPort;
    private final int anchorSlot;
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private final AtomicInteger commitsToReject = new AtomicInteger();
    private final AtomicInteger rejectedCommits = new AtomicInteger();
    private volatile byte[] commitError = "-CLUSTERDOWN The cluster is down\r\n"
            .getBytes(StandardCharsets.US_ASCII);

    TargetRejectingProxy(int upstreamPort) throws IOException {
        this(upstreamPort, -1);
    }

    TargetRejectingProxy(int upstreamPort, int anchorSlot) throws IOException {
        this.anchorSlot = anchorSlot;
        this.upstreamPort = upstreamPort;
        Thread acceptor = new Thread(this::acceptLoop, "target-proxy-accept");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    int port() {
        return server.getLocalPort();
    }

    int rejectedCommits() {
        return rejectedCommits.get();
    }

    /** The next {@code count} EVAL commands are answered with {@code error}, a RESP error line. */
    void rejectNextCommits(int count, String error) {
        commitError = error.getBytes(StandardCharsets.US_ASCII);
        commitsToReject.set(count);
    }

    void rejectEveryCommit(String error) {
        commitError = error.getBytes(StandardCharsets.US_ASCII);
        commitsToReject.set(Integer.MAX_VALUE);
    }

    void stopRejecting() {
        commitsToReject.set(0);
    }

    private void acceptLoop() {
        while (true) {
            Socket client;
            try {
                client = server.accept();
            } catch (IOException closed) {
                return; // close() shut the listening socket down
            }
            try {
                Socket upstream = new Socket(InetAddress.getLoopbackAddress(), upstreamPort);
                sockets.add(client);
                sockets.add(upstream);
                Thread downlink = new Thread(() -> {
                    try (upstream; client) {
                        upstream.getInputStream().transferTo(client.getOutputStream());
                    } catch (IOException ignored) {
                        // Either end went away; closing both sockets stops the uplink too.
                    } finally {
                        sockets.remove(client);
                        sockets.remove(upstream);
                    }
                }, "target-proxy-downlink");
                downlink.setDaemon(true);
                downlink.start();
                Thread uplink = new Thread(() -> relay(client, upstream), "target-proxy-uplink");
                uplink.setDaemon(true);
                uplink.start();
            } catch (IOException error) {
                closeQuietly(client);
            }
        }
    }

    /** Client to target: the worker only ever sends RESP arrays of bulk strings. */
    private void relay(Socket client, Socket upstream) {
        try (client; upstream) {
            InputStream fromClient = client.getInputStream();
            OutputStream toClient = client.getOutputStream();
            OutputStream toServer = upstream.getOutputStream();
            while (true) {
                ByteArrayOutputStream raw = new ByteArrayOutputStream();
                List<byte[]> command = readArray(fromClient, raw);
                if (command == null)
                    return;
                if ("EVAL".equalsIgnoreCase(word(command.get(0)))
                        && command.size() == 9
                        && (anchorSlot < 0 || io.github.susongyan.redisops.worker.protocol.RedisSlot
                                .of(command.get(3)) == anchorSlot)
                        && commitsToReject.getAndUpdate(remaining -> Math.max(0, remaining - 1)) > 0) {
                    rejectedCommits.incrementAndGet();
                    toClient.write(commitError);
                    toClient.flush();
                    continue;
                }
                toServer.write(raw.toByteArray());
                toServer.flush();
            }
        } catch (IOException ignored) {
            // Either end closed the connection; try-with-resources closes both sockets.
        }
    }

    private static List<byte[]> readArray(InputStream input, ByteArrayOutputStream raw) throws IOException {
        int marker = input.read();
        if (marker < 0)
            return null;
        raw.write(marker);
        if (marker != '*')
            throw new IOException("the test proxy only parses RESP arrays");
        int count = Integer.parseInt(line(input, raw));
        List<byte[]> arguments = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            raw.write(input.read());
            int length = Integer.parseInt(line(input, raw));
            byte[] value = new byte[length];
            new DataInputStream(input).readFully(value);
            raw.write(value);
            raw.write(input.read());
            raw.write(input.read());
            arguments.add(value);
        }
        return arguments;
    }

    private static String line(InputStream input, ByteArrayOutputStream raw) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int previous = -1;
        while (true) {
            int current = input.read();
            if (current < 0)
                throw new EOFException("command line ended");
            raw.write(current);
            if (previous == '\r' && current == '\n')
                return new String(buffer.toByteArray(), 0, buffer.size() - 1, StandardCharsets.US_ASCII);
            buffer.write(current);
            previous = current;
        }
    }

    private static String word(byte[] value) {
        return new String(value, StandardCharsets.US_ASCII);
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // Best effort in a test proxy.
        }
    }

    @Override
    public void close() throws IOException {
        server.close();
        for (Socket socket : sockets)
            closeQuietly(socket);
    }
}
