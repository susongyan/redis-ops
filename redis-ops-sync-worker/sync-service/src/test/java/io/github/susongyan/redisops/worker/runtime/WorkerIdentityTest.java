package io.github.susongyan.redisops.worker.runtime;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.io.ClassPathResource;

import static org.junit.jupiter.api.Assertions.*;

class WorkerIdentityTest {
    @Test
    void readsLocationFromDeploymentVariablesWithoutChangingInstanceName() throws java.io.IOException {
        var defaults = new YamlPropertySourceLoader().load("worker", new ClassPathResource("application.yml"));
        new ApplicationContextRunner()
                .withInitializer(context -> defaults.forEach(context.getEnvironment().getPropertySources()::addLast))
                .withUserConfiguration(WorkerIdentity.class)
                .withPropertyValues("SYNC_ENGINE_INSTANCE_ID=worker-1", "SYNC_ENGINE_REGION_CODE=cn-east",
                        "SYNC_ENGINE_IDC_CODE=sh-idc-01")
                .run(context -> {
                    WorkerIdentity identity = context.getBean(WorkerIdentity.class);
                    assertEquals("worker-1", identity.instanceName());
                    assertEquals("cn-east", identity.regionCode());
                    assertEquals("sh-idc-01", identity.idcCode());
                });
    }

    @Test
    void locationIsOptionalAndTrimmed() {
        WorkerIdentity defaults = new WorkerIdentity("worker-1", "", 8081, -1);
        assertEquals("", defaults.regionCode());
        assertEquals("", defaults.idcCode());
        WorkerIdentity partial = new WorkerIdentity("worker-1", "", 8081, -1, "  cn-east  ", "  ");
        assertEquals("cn-east", partial.regionCode());
        assertEquals("", partial.idcCode());
    }

    @Test
    void invalidLocationCodesAreUnknownWithoutTruncatingOrDiscardingTheOtherCode() {
        String maximum = "a".repeat(64);
        WorkerIdentity partial = new WorkerIdentity("worker-1", "10.0.0.1", 8081, -1,
                " " + maximum + " ", maximum + "x");
        assertEquals(maximum, partial.regionCode());
        assertEquals("", partial.idcCode());
        WorkerIdentity absent = new WorkerIdentity("worker-1", "10.0.0.1", 8081, -1, maximum + "x", null);
        assertEquals("", absent.regionCode());
        assertEquals("", absent.idcCode());
    }

    @Test
    void trimsConfiguredInstanceName() {
        assertEquals("worker-1", new WorkerIdentity("  worker-1  ", "", 8081, -1).instanceName());
    }

    @Test
    void fallsBackToLocalSyncWhenInstanceNameBlank() {
        assertEquals("local-sync", new WorkerIdentity("  ", "", 8081, -1).instanceName());
    }

    @Test
    void autoDetectsWorkerIpWhenBlank() {
        String ip = new WorkerIdentity("worker-1", "", 8081, -1).workerIp();
        // Auto-detection may legitimately fail on exotic hosts (returns null); when it
        // resolves it must not be a loopback address.
        if (ip != null)
            assertFalse(ip.startsWith("127."));
    }

    @Test
    void rejectsNonLiteralConfiguredIp() {
        assertThrows(IllegalArgumentException.class,
                () -> new WorkerIdentity("worker-1", "not-an-ip", 8081, -1));
    }

    @Test
    @EnabledIfSystemProperty(named = "worker.identity.loopback.test", matches = "true")
    void rejectsLoopbackConfiguredIp() {
        assertThrows(IllegalArgumentException.class, () -> new WorkerIdentity("worker-1", "127.0.0.1", 8081, -1));
    }

    @Test
    void reportsActuatorPortWhenManagementPortSplits() {
        assertEquals(15295, new WorkerIdentity("worker-1", "", 8081, 15295).workerPort());
    }

    @Test
    void reportsServerPortWhenManagementPortUnset() {
        assertEquals(8081, new WorkerIdentity("worker-1", "", 8081, -1).workerPort());
    }

    @Test
    void reportsSharedPortWhenManagementEqualsServerPort() {
        assertEquals(15295, new WorkerIdentity("worker-1", "", 15295, 15295).workerPort());
    }
}
