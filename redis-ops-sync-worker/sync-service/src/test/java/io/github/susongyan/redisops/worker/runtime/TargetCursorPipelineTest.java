package io.github.susongyan.redisops.worker.runtime;

import io.github.susongyan.redisops.worker.protocol.RespCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

/** Cold reads and one metadata command per confirmed prefix, with no business payload. */
@Timeout(15)
class TargetCursorPipelineTest {
    private static final TargetFence FENCE = new TargetFence("epoch", 3, "runtime", "worker", Instant.EPOCH);
    private static final TargetCheckpoint NEXT = new TargetCheckpoint("epoch", 3, "source", 120, 0, Instant.EPOCH);

    @Test
    void oneEvalPerPrefixWithNoPreflightAndLegacyCursorBytesPreserved() throws Exception {
        assertEquals(new TargetCommandSession.ControlState(Optional.of(FENCE), Optional.of(NEXT)), exchange(":1\r\n"));
    }

    @Test
    void staleWriterCannotCommit() {
        var failure = assertThrows(ExecutionException.class, () -> exchange(":-1\r\n"));
        assertInstanceOf(TargetCommandSession.FencingException.class, failure.getCause());
    }

    @Test
    void conflictingCursorCannotBeOverwritten() {
        var failure = assertThrows(ExecutionException.class, () -> exchange(":0\r\n"));
        assertInstanceOf(SyncBlockedException.class, failure.getCause());
    }

    @Test
    void lostReplyCannotConfirmTheWindow() {
        var failure = assertThrows(ExecutionException.class, () -> exchange(""));
        assertInstanceOf(IOException.class, failure.getCause());
    }

    private static TargetCommandSession.ControlState exchange(String replies) throws Exception {
        var lease = new LeaseGuard(Duration.ZERO);
        lease.grant(Duration.ofMinutes(1));
        var timeout = Duration.ofSeconds(5);
        var cursor = ClusterSlotKeyspace.cursor(17, "source", 9000);
        var fence = ClusterSlotKeyspace.fence(17, "source", 9000);
        try (var listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
                var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var endpoint = new RedisEndpoint("127.0.0.1", listener.getLocalPort());
            try (var profile = new WorkerRedisConnectionProfile(2, WorkerClusterMode.CLUSTER,
                    List.of(endpoint.address()), null, null, "NONE", null);
                    var session = TargetCommandSession.clusterSlot(profile, endpoint, 17, timeout, timeout,
                            "source", 9000);
                    var peer = listener.accept()) {
                peer.setSoTimeout(5000);
                var result = executor.submit(() -> {
                    session.publishFence(FENCE, lease);
                    session.readControlState(lease);
                    session.writeCursor(NEXT, lease);
                    return session.readControlState(lease);
                });
                var codec = new RespCodec(peer.getInputStream(), peer.getOutputStream());
                expect(codec, "GET", fence);
                expect(codec, "GET", cursor);
                byte[] old = "epoch\t2\t\t100\t0".getBytes(US_ASCII);
                peer.getOutputStream().write(("$-1\r\n" + bulk(old)).getBytes(US_ASCII));
                expectEval(codec, fence, cursor, new byte[0], old, "1", FENCE.encode());
                peer.getOutputStream().write(":1\r\n".getBytes(US_ASCII));
                expectEval(codec, fence, cursor, FENCE.encode(), old, "2", NEXT.encode());
                peer.getOutputStream().write(replies.getBytes(US_ASCII));
                peer.shutdownOutput();
                return result.get(5, TimeUnit.SECONDS);
            }
        }
    }

    private static void expectEval(RespCodec codec, byte[] fence, byte[] cursor, byte[] previousOwner,
            byte[] previousCursor, String key, byte[] value) throws IOException {
        var command = codec.readCommandArguments(4096, 9);
        assertEquals(9, command.size());
        assertEquals("EVAL", new String(command.getFirst(), US_ASCII));
        int i = 2;
        for (byte[] bytes : List.of("2".getBytes(US_ASCII), fence, cursor, previousOwner, previousCursor,
                key.getBytes(US_ASCII), value))
            assertArrayEquals(bytes, command.get(i++));
    }

    private static void expect(RespCodec codec, String verb, byte[]... arguments) throws IOException {
        var command = codec.readCommandArguments(4096, 3);
        assertEquals(arguments.length + 1, command.size());
        assertEquals(verb, new String(command.getFirst(), US_ASCII));
        for (int i = 0; i < arguments.length; i++)
            assertArrayEquals(arguments[i], command.get(i + 1));
    }

    private static String bulk(byte[] value) {
        return "$" + value.length + "\r\n" + new String(value, US_ASCII) + "\r\n";
    }
}
