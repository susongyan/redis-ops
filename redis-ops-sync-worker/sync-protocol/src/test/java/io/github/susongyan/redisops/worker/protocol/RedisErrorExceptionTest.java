package io.github.susongyan.redisops.worker.protocol;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class RedisErrorExceptionTest {
    @Test
    void messageKeepsTheHistoricalCommandFailedFormat() {
        RedisErrorException error = new RedisErrorException("SET heartbeat", "CLUSTERDOWN The cluster is down");
        assertEquals("SET heartbeat failed: CLUSTERDOWN The cluster is down", error.getMessage());
        assertEquals("CLUSTERDOWN The cluster is down", error.errorText());
    }

    @Test
    void errorClassFollowsTheSharedTable() {
        assertEquals(TargetErrorClass.TRANSIENT,
                new RedisErrorException("SET heartbeat", "CLUSTERDOWN The cluster is down").errorClass());
        assertEquals(TargetErrorClass.TRANSIENT,
                new RedisErrorException("SET heartbeat", "MOVED 3999 127.0.0.1:6391").errorClass());
        assertEquals(TargetErrorClass.PERMANENT,
                new RedisErrorException("SET heartbeat", "ERR heartbeat rejected").errorClass());
        assertEquals(TargetErrorClass.PERMANENT,
                new RedisErrorException("SET heartbeat", "SOMETHINGNEW").errorClass());
    }

    @Test
    void staysAProtocolExceptionForExistingCallers() {
        assertInstanceOf(RespProtocolException.class, new RedisErrorException("SET heartbeat", "ERR"));
    }
}
