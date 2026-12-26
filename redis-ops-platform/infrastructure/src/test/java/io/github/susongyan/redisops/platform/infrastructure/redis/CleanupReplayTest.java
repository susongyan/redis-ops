package io.github.susongyan.redisops.platform.infrastructure.redis;

import io.github.susongyan.redisops.platform.domain.asset.ClusterMode;
import io.github.susongyan.redisops.platform.domain.asset.RedisConnectionProfile;
import io.lettuce.core.*;
import io.github.susongyan.redisops.platform.domain.validation.RedisValidationPort.UnlinkFailure;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CleanupReplayTest {
    @Test
    void promotionCanLeaveAFormerMasterFlaggedWithoutSlots() {
        String stale = "old 127.0.0.1:10001@20001 master - 0 1 1 connected";
        String current = "new 127.0.0.1:10002@20002 myself,master - 0 1 2 connected 0-16383";
        var owners = LettuceRedisValidationAdapter.masterEndpoints(stale + "\n" + current);
        assertEquals(1, owners.size());
        assertEquals("new", owners.getFirst()[0]);
        assertThrows(IllegalStateException.class, () -> LettuceRedisValidationAdapter.masterEndpoints(stale));
    }

    @Test
    @SuppressWarnings("unchecked")
    void partialUnlinkMustNotDeleteAReplacementOnRetry() throws Exception {
        var client = mock(RedisClient.class);
        when(client.getOptions()).thenCallRealMethod();
        doCallRealMethod().when(client).setOptions(any());
        StatefulRedisConnection<byte[], byte[]> connection = mock(StatefulRedisConnection.class);
        RedisAsyncCommands<byte[], byte[]> commands = mock(RedisAsyncCommands.class);
        when(client.connect(eq(ByteArrayCodec.INSTANCE), any(RedisURI.class))).thenReturn(connection);
        when(connection.async()).thenReturn(commands);
        byte[] first = {1}, second = {2};
        RedisFuture<Long> success = mock(RedisFuture.class);
        RedisFuture<Long> failure = mock(RedisFuture.class);
        var deletions = new AtomicInteger();
        when(commands.unlink(first)).thenReturn(success);
        when(commands.unlink(second)).thenReturn(failure);
        // The business recreates the first key after each successful deletion.
        when(success.get()).thenAnswer(call -> {
            deletions.incrementAndGet();
            return 1L;
        });
        when(failure.get()).thenThrow(new ExecutionException(new RedisCommandExecutionException("TRYAGAIN lab")));
        try (var factory = mockStatic(RedisClient.class, withSettings().mockMaker(org.mockito.MockMakers.INLINE))) {
            factory.when(RedisClient::create).thenReturn(client);
            var adapter = new LettuceRedisValidationAdapter(id -> new RedisConnectionProfile(id,
                    ClusterMode.STANDALONE, List.of("127.0.0.1:1"), null, null, "NONE", null));
            try {
                var partial = assertThrows(UnlinkFailure.class,
                        () -> adapter.unlinkIfPresentBatch(1, 0, List.of(first, second)));
                assertInstanceOf(RedisCommandExecutionException.class, partial.getCause());
                assertEquals(1, partial.confirmed());
                assertEquals(1, partial.unaffected());
                assertEquals(0, partial.unknown());
                assertEquals(1, deletions.get(), "successful prefix must not be replayed");
                verify(connection, times(1)).flushCommands();
                assertFalse(client.getOptions().isAutoReconnect());
            } finally {
                adapter.shutdown();
            }
        }
    }
}
