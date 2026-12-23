package io.github.susongyan.redisops.worker.runtime;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.susongyan.redisops.worker.persistence.WorkerRegistryMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.info.BuildProperties;

import java.sql.SQLException;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class WorkerHeartbeatTest {
    @SuppressWarnings("unchecked")
    private static ObjectProvider<BuildProperties> build(String version) {
        ObjectProvider<BuildProperties> provider = mock(ObjectProvider.class);
        if (version == null)
            when(provider.getIfAvailable()).thenReturn(null);
        else {
            BuildProperties properties = mock(BuildProperties.class);
            when(properties.getVersion()).thenReturn(version);
            when(provider.getIfAvailable()).thenReturn(properties);
        }
        return provider;
    }

    @Test
    void upsertsStableIdentityIpVersionAndPort() {
        WorkerRegistryMapper registry = mock(WorkerRegistryMapper.class);
        WorkerHeartbeat heartbeat = new WorkerHeartbeat(registry,
                new WorkerIdentity("worker-1", "10.1.2.3", 8081, 15295, " cn-east ", " sh-idc-01 "), build("0.1.0"), 7,
                3);

        heartbeat.beat();

        ArgumentCaptor<Instant> started = ArgumentCaptor.forClass(Instant.class);
        // The actuator port (15295), not server.port, is what the registry row must carry —
        // that is the port the platform fetches /actuator/workerload on.
        verify(registry).upsertForDispatch(eq("worker-1"), eq("10.1.2.3"), eq(15295), eq("0.1.0"),
                started.capture(), eq("cn-east"), eq("sh-idc-01"), startsWith("worker-1-"), eq(7), eq(3));
        assertNotNull(started.getValue());
        verifyNoMoreInteractions(registry);
    }

    @Test
    void fallsBackToUnknownVersionWhenBuildInfoMissing() {
        WorkerRegistryMapper registry = mock(WorkerRegistryMapper.class);
        WorkerHeartbeat heartbeat = new WorkerHeartbeat(registry, new WorkerIdentity("worker-1", "", 8081, -1),
                build(null));

        heartbeat.beat();

        verify(registry).upsertForDispatch(eq("worker-1"), any(), anyInt(), eq("unknown"), any(Instant.class),
                eq(""), eq(""), anyString(), eq(2), eq(1));
    }

    @Test
    void missingColumnsFallBackUntilTheMigrationIsAppliedAndWarnOnlyOnce() {
        WorkerRegistryMapper registry = mock(WorkerRegistryMapper.class);
        var missing = new IllegalStateException(new SQLException("unknown column", "42S22", 1054));
        when(registry.upsertForDispatch(anyString(), any(), anyInt(), anyString(), any(), anyString(), anyString(),
                anyString(), anyInt(), anyInt()))
                .thenThrow(missing).thenThrow(missing).thenReturn(1);
        when(registry.upsertWithLocation(anyString(), any(), anyInt(), anyString(), any(), anyString(), anyString()))
                .thenThrow(missing);
        WorkerHeartbeat heartbeat = new WorkerHeartbeat(registry,
                new WorkerIdentity("worker-1", "10.1.2.3", 8081, -1, "east", "a"), build("1"));
        Logger logger = (Logger) LoggerFactory.getLogger(WorkerHeartbeat.class);
        var messages = new ListAppender<ILoggingEvent>();
        messages.start();
        logger.addAppender(messages);
        try {
            heartbeat.onReady();
            heartbeat.beat();
            heartbeat.beat();
            verify(registry, times(3)).upsertForDispatch(eq("worker-1"), eq("10.1.2.3"), eq(8081), eq("1"),
                    any(Instant.class), eq("east"), eq("a"), anyString(), eq(2), eq(1));
            verify(registry, times(2)).upsert(eq("worker-1"), eq("10.1.2.3"), eq(8081), eq("1"), any(Instant.class));
            assertEquals(1,
                    messages.list.stream().filter(event -> event.getFormattedMessage().contains("V53")).count());
        } finally {
            logger.detachAppender(messages);
            messages.stop();
        }
    }

    @Test
    void heartbeatFailureDoesNotPropagate() {
        WorkerRegistryMapper registry = mock(WorkerRegistryMapper.class);
        when(registry.upsertForDispatch(anyString(), any(), anyInt(), anyString(), any(), anyString(), anyString(),
                anyString(), anyInt(), anyInt()))
                .thenThrow(new IllegalStateException(new SQLException("grants missing", "42000", 1142)));
        WorkerHeartbeat heartbeat = new WorkerHeartbeat(registry, new WorkerIdentity("worker-1", "", 8081, -1),
                build("0.1.0"));

        assertDoesNotThrow(heartbeat::beat);
        verify(registry, never()).upsert(anyString(), any(), anyInt(), anyString(), any());
    }
}
