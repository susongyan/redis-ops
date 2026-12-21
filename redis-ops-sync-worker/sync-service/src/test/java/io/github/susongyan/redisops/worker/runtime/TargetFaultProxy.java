package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.*;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;

/**
 * Single-connection fault injector for an isolated Redis, never a production endpoint. Serves
 * exactly one client connection and forwards it to the target command by command, so the reply
 * order is preserved for pipelined requests. The policy decides per request whether it is
 * forwarded normally, dropped before it reaches the target, or forwarded with its reply dropped.
 */
final class TargetFaultProxy implements AutoCloseable {
    enum Action {
        FORWARD, CUT_BEFORE, CUT_AFTER
    }

    interface Policy {
        /** Decides for the {@code ordinal}-th request (1-based) of the proxied connection. */
        Action onRequest(int ordinal, byte[][] args) throws Exception;
    }

    /** Runs on the proxy thread; a failure surfaces as an exception of {@link #close()}. */
    interface Hook {
        void run() throws Exception;
    }

    private final ServerSocket listener;
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private final Future<?> result;
    private volatile boolean connected;

    TargetFaultProxy(int targetPort, Policy policy) throws IOException {
        listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        result = executor.submit(() -> {
            try (var inbound = listener.accept()) {
                connected = true;
                try (var upstream = new Socket("127.0.0.1", targetPort)) {
                    serve(inbound, upstream, policy);
                }
            } catch (EOFException expected) {
                // Caller closed a normally completed connection.
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            } catch (Exception hookFailure) {
                throw new IllegalStateException("fault hook failed", hookFailure);
            }
        });
    }

    private static void serve(Socket inbound, Socket upstream, Policy policy) throws Exception {
        inbound.setSoTimeout(10000);
        upstream.setSoTimeout(10000);
        var downstream = new RespCodec(inbound.getInputStream(), inbound.getOutputStream());
        var target = new RespCodec(upstream.getInputStream(), upstream.getOutputStream());
        int ordinal = 0;
        while (true) {
            RespValue.Array request = (RespValue.Array) downstream.read();
            byte[][] args = request.values().stream().map(v -> ((RespValue.Bulk) v).value())
                    .toArray(byte[][]::new);
            Action action = policy.onRequest(++ordinal, args);
            if (action == Action.CUT_BEFORE)
                return;
            target.writeCommand(args);
            RespValue reply = target.read();
            if (action == Action.CUT_AFTER)
                return;
            write(reply, inbound.getOutputStream());
            inbound.getOutputStream().flush();
        }
    }

    String endpoint() {
        return "127.0.0.1:" + listener.getLocalPort();
    }

    /** Policy that cuts the {@code exec}-th EXEC of the connection (1-based), before or after forwarding it. */
    static Policy cutExec(int exec, boolean before, Hook hook) {
        return onExec(exec, hook, before ? Action.CUT_BEFORE : Action.CUT_AFTER);
    }

    /**
     * Policy that runs {@code hook} when the {@code exec}-th EXEC of the connection (1-based) is
     * about to be forwarded, then forwards it normally: the reply the target gives afterwards
     * reaches the client, so a WATCH broken by the hook surfaces as an aborted EXEC.
     */
    static Policy hookExec(int exec, Hook hook) {
        return onExec(exec, hook, Action.FORWARD);
    }

    /**
     * Policy that cuts the connection around the {@code n}-th command named {@code command} of the
     * connection (1-based, across pipelines): after forwarding it its reply is lost and so is
     * everything the client had queued behind it — a node pipeline cut in the middle.
     */
    static Policy cutCommand(String command, int n, boolean before) {
        int[] seen = {0};
        return (ordinal, args) -> command.equalsIgnoreCase(new String(args[0], StandardCharsets.US_ASCII))
                && ++seen[0] == n
                        ? before ? Action.CUT_BEFORE : Action.CUT_AFTER
                        : Action.FORWARD;
    }

    private static Policy onExec(int exec, Hook hook, Action action) {
        int[] seen = {0};
        return (ordinal, args) -> isExec(args) && ++seen[0] == exec
                ? act(hook, action)
                : Action.FORWARD;
    }

    private static Action act(Hook hook, Action action) throws Exception {
        hook.run();
        return action;
    }

    private static boolean isExec(byte[][] args) {
        return new String(args[0], StandardCharsets.US_ASCII).equals("EXEC");
    }

    private static void write(RespValue value, OutputStream out) throws IOException {
        if (value == RespValue.NullValue.INSTANCE) {
            out.write("$-1\r\n".getBytes(StandardCharsets.US_ASCII));
            return;
        }
        if (value instanceof RespValue.Bulk bulk) {
            line(out, "$" + bulk.value().length);
            out.write(bulk.value());
            line(out, "");
        } else if (value instanceof RespValue.Simple simple)
            line(out, "+" + simple.value());
        else if (value instanceof RespValue.Error error)
            line(out, "-" + error.value());
        else if (value instanceof RespValue.IntegerValue integer)
            line(out, ":" + integer.value());
        else if (value instanceof RespValue.Array array) {
            line(out, "*" + array.values().size());
            for (var item : array.values())
                write(item, out);
        } else
            throw new IOException("unexpected fixture reply");
    }

    private static void line(OutputStream out, String value) throws IOException {
        out.write((value + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() throws Exception {
        try {
            listener.close();
            result.get(12, TimeUnit.SECONDS);
        } catch (ExecutionException error) {
            // Closing the listener before any client connected ends the accept with an exception.
            if (connected)
                throw error;
        } finally {
            executor.shutdownNow();
        }
    }
}
