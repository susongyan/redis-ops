package io.github.susongyan.redisops.platform.logging;

import static org.junit.jupiter.api.Assertions.*;

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.joran.JoranConfigurator;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.rolling.RollingFileAppender;
import ch.qos.logback.core.rolling.SizeAndTimeBasedRollingPolicy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.logging.LoggingInitializationContext;
import org.springframework.mock.env.MockEnvironment;

class DailyLoggingTest {
    @TempDir
    Path directory;

    @RepeatedTest(20)
    void activeLogMovesToNextDateWithoutRestart() throws Exception {
        var environment = new MockEnvironment()
                .withProperty("log-dir", directory.toString())
                .withProperty("spring.application.name", "logging-test")
                .withProperty("logging.logback.rollingpolicy.max-history", "1")
                .withProperty("logging.logback.rollingpolicy.file-name-pattern",
                        "ignored/%d{yyyy-MM-dd}/ignored.%i.log");
        // Isolate the test from the JVM-wide logging context.
        var constructor = Class.forName("org.springframework.boot.logging.logback.SpringBootJoranConfigurator")
                .getDeclaredConstructor(LoggingInitializationContext.class);
        constructor.setAccessible(true);
        var configurator = (JoranConfigurator) constructor.newInstance(new LoggingInitializationContext(environment));
        var context = new LoggerContext();
        context.setMDCAdapter(new ch.qos.logback.classic.util.LogbackMDCAdapter());
        try {
            configurator.setContext(context);
            configurator.doConfigure(getClass().getResource("/logback-spring.xml"));
            var appender = (RollingFileAppender<ILoggingEvent>) context.getLogger("ROOT").getAppender("DAILY_FILE");
            assertTrue(appender.isStarted());
            var policy = (SizeAndTimeBasedRollingPolicy<ILoggingEvent>) appender.getRollingPolicy();
            assertEquals(14, policy.getMaxHistory());
            // Complete startup retention before jumping the clock a whole day. Logback 1.5.11
            // shares the rolling calendar with its asynchronous archive remover.
            assertTrue(policy.isCleanHistoryOnStart());
            var cleanup = ch.qos.logback.core.rolling.TimeBasedRollingPolicy.class.getDeclaredField("cleanUpFuture");
            cleanup.setAccessible(true);
            ((Future<?>) cleanup.get(policy)).get(10, TimeUnit.SECONDS);
            var clock = policy.getTimeBasedFileNamingAndTriggeringPolicy();
            var today = Instant.ofEpochMilli(clock.getCurrentTime()).atZone(ZoneId.systemDefault()).toLocalDate();
            var logger = context.getLogger("daily-test");
            logger.info("before-rollover");
            var first = datedLog(directory, today.toString());
            assertTrue(Files.readString(first).contains("before-rollover"));
            assertTrue(Files.readString(first).contains("logging-test"));
            clock.setCurrentTime(
                    today.plusDays(1).atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli() + 1000);
            logger.info("after-rollover");
            var second = datedLog(directory, today.plusDays(1).toString());
            assertTrue(Files.readString(second).contains("after-rollover"));
            assertFalse(Files.readString(first).contains("after-rollover"));
            // No fixed active file at the log root: the active file always lives in a date directory.
            try (var rootFiles = Files.list(directory)) {
                assertTrue(rootFiles.filter(Files::isRegularFile).findAny().isEmpty());
            }
        } finally {
            context.stop();
        }
    }

    // The active file lives in the rolling date directory; there is no fixed
    // file at the log root, so locate the log by its date directory.
    private static Path datedLog(Path root, String date) throws IOException {
        try (var files = Files.walk(root)) {
            return files.filter(Files::isRegularFile)
                    .filter(file -> date.equals(file.getParent().getFileName().toString()))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("no log file found under date directory " + date));
        }
    }
}
