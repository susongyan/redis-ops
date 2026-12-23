package io.github.susongyan.redisops.worker.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.env.Environment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertySourcesPropertyResolver;
import java.util.Map;

/**
 * The packaged {@code application-dev.yml} is an intentionally empty marker:
 * local development needs no overlay properties (base defaults already target
 * the local compose MySQL). The guard locks the one real contract — the
 * worker never runs Flyway under any profile, because the database schema is
 * owned by the Platform.
 */
class LocalDevOverlayConfigTest {

    @Configuration(proxyBeanMethods = false)
    static class Bare {

    }

    @Test
    void runtimeLeaseDefaultsAndOverridesAreIndependentOfControlLease() throws Exception {
        var sources = new MutablePropertySources();
        new YamlPropertySourceLoader().load("worker", new ClassPathResource("application.yml"))
                .forEach(sources::addLast);
        var settings = new PropertySourcesPropertyResolver(sources);
        assertThat(settings.getProperty("sync.engine.lease-seconds")).isEqualTo("60");
        assertThat(settings.getProperty("sync.engine.lease-renew-interval-ms")).isEqualTo("10000");
        assertThat(settings.getProperty("sync.engine.control-lease-seconds")).isEqualTo("30");
        sources.addFirst(new MapPropertySource("deployment", Map.of(
                "SYNC_ENGINE_LEASE_SECONDS", "45", "SYNC_ENGINE_LEASE_RENEW_INTERVAL_MS", "6000")));
        assertThat(settings.getProperty("sync.engine.lease-seconds")).isEqualTo("45");
        assertThat(settings.getProperty("sync.engine.lease-renew-interval-ms")).isEqualTo("6000");
        assertThat(settings.getProperty("sync.engine.control-lease-seconds")).isEqualTo("30");
    }

    @Test
    void devOverlayStaysAMarkerAndNeverEnablesWorkerFlyway() {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(Bare.class)
                .web(WebApplicationType.NONE)
                .run("--spring.profiles.active=dev")) {
            Environment environment = context.getEnvironment();
            assertThat(environment.getActiveProfiles()).contains("dev");
            assertThat(environment.getProperty("spring.flyway.enabled")).isEqualTo("false");
        }
    }

    @Test
    void profileLessStartupKeepsWorkerFlywayOff() {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(Bare.class)
                .web(WebApplicationType.NONE)
                .run()) {
            assertThat(context.getEnvironment().getProperty("spring.flyway.enabled")).isEqualTo("false");
        }
    }
}
