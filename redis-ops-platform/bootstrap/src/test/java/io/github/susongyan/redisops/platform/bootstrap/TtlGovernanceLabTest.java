package io.github.susongyan.redisops.platform.bootstrap;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.susongyan.redisops.platform.api.governance.CleanupGovernanceController;
import io.github.susongyan.redisops.platform.api.governance.TtlGovernanceController;
import io.github.susongyan.redisops.platform.application.IdempotencyService;
import io.github.susongyan.redisops.platform.application.LocalJobRunner;
import io.github.susongyan.redisops.platform.application.alert.AlertService;
import io.github.susongyan.redisops.platform.application.governance.CleanupGovernanceService;
import io.github.susongyan.redisops.platform.application.governance.TtlGovernanceService;
import io.github.susongyan.redisops.platform.common.BusinessException;
import io.github.susongyan.redisops.platform.domain.asset.*;
import io.github.susongyan.redisops.platform.domain.governance.*;
import io.github.susongyan.redisops.platform.domain.validation.RedisValidationPort;
import io.github.susongyan.redisops.platform.infrastructure.distribution.BoundedDistributionRedis;
import io.github.susongyan.redisops.platform.infrastructure.persistence.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Supplier;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.support.TransactionTemplate;
import static io.github.susongyan.redisops.platform.domain.governance.TtlGovernanceStatus.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Real request transactions, after-commit executor, MyBatis, audit, preflight and Redis writes.
 * Asset lookup and alerts are doubles. Write barriers delegate to real Redis. No Spring Boot, discovery or shared DB.
 */
@EnabledIfEnvironmentVariable(named = "LAB_DB", matches = "lab[a-f0-9]{20}")
@EnabledIfEnvironmentVariable(named = "LAB_REDIS_AUTH", matches = "[a-f0-9]{48}")
@Timeout(50)
class TtlGovernanceLabTest extends TtlLabFixture {
    private static final String ACTOR = "lab-operator";
    private static JdbcTemplate jdbc;
    private static SqlSessionTemplate sql;
    private static TransactionTemplate tx;
    private LocalJobRunner runner;
    private TtlGovernanceService service;
    private CleanupGovernanceService cleanup;
    private RedisValidationPort writes;

    @BeforeAll
    static void schema() {
        String name = System.getenv("LAB_DB");
        int port = Integer.parseInt(System.getenv("LAB_SQL_PORT"));
        var ds = new DriverManagerDataSource("jdbc:mysql://127.0.0.1:" + port + "/" + name
                + "?connectTimeout=3000&socketTimeout=5000", name, System.getenv("LAB_DB_AUTH"));
        jdbc = new JdbcTemplate(ds);
        assertEquals(name, jdbc.queryForObject("SELECT DATABASE()", String.class));
        assertEquals(0, jdbc.queryForObject(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()", Integer.class));
        var migrations = new ResourceDatabasePopulator();
        for (String file : List.of("V1__asset_management", "V2__complete_asset_management", "V21__ttl_governance",
                "V22__cleanup_governance",
                "V33__audit_change_details", "V42__governance_run_heartbeat"))
            migrations.addScript(new ClassPathResource("db/migration/" + file + ".sql"));
        migrations.execute(ds);
        // Only the audit column of V32; unrelated sync and failover tables are not loaded here.
        jdbc.execute("ALTER TABLE audit_log ADD COLUMN operator_snapshot JSON NULL");
        var cfg = new Configuration(new Environment("lab", new SpringManagedTransactionFactory(), ds));
        cfg.addMapper(TtlGovernanceMapper.class);
        cfg.addMapper(AssetMapper.class);
        cfg.addMapper(IdempotencyMapper.class);
        cfg.addMapper(CleanupGovernanceMapper.class);
        sql = new SqlSessionTemplate(new SqlSessionFactoryBuilder().build(cfg));
        tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
    }

    @BeforeEach
    void setup() {
        runner = new LocalJobRunner(1, 4);
        writes = mock(RedisValidationPort.class, org.mockito.AdditionalAnswers.delegatesTo(adapter));
        service = instance();
    }

    private TtlGovernanceService instance() {
        var clusters = mock(ClusterRepository.class);
        when(clusters.findById(1L)).thenReturn(Optional.of(new RedisCluster(1L, "lab", "lab", null, ACTOR,
                null, null, ClusterMode.STANDALONE, null, "127.0.0.1:" + System.getenv("LAB_REDIS_PORT"), null,
                ClusterStatus.ACTIVE, 0, Instant.now(), Instant.now())));
        var audits = new MyBatisAuditRepository(sql.getMapper(AssetMapper.class),
                new ActorSnapshots(jdbc, new ObjectMapper()));
        cleanup = new CleanupGovernanceService(new MyBatisCleanupGovernanceRepository(
                sql.getMapper(CleanupGovernanceMapper.class)), clusters, audits, runner, writes,
                new BoundedDistributionRedis(profiles), mock(AlertService.class), tx.getTransactionManager());
        return new TtlGovernanceService(new MyBatisTtlGovernanceRepository(sql.getMapper(TtlGovernanceMapper.class)),
                clusters, audits, runner, writes, new BoundedDistributionRedis(profiles), mock(AlertService.class),
                tx.getTransactionManager());
    }

    @AfterEach
    void stop() {
        if (runner != null)
            runner.destroy();
    }

    private <T> T request(Supplier<T> action) {
        return tx.execute(status -> action.get());
    }

    // An executor barrier, not a sleep or an assumption about how fast a page completes.
    private void drain() throws InterruptedException {
        var reached = new CountDownLatch(1);
        runner.submit("lab-barrier", reached::countDown);
        assertTrue(reached.await(20, TimeUnit.SECONDS));
    }

    private TtlGovernanceTask create(String pattern, long cap, int rate) {
        return request(() -> service.create(1, db, pattern, 600, rate, cap, ACTOR));
    }

    private TtlGovernanceTask approve(TtlGovernanceTask task) throws InterruptedException {
        long id = task.id();
        request(() -> service.dryRun(id, task.version(), ACTOR, UUID.randomUUID().toString()));
        drain();
        var ready = service.get(id);
        assertEquals(AWAITING_APPROVAL, ready.status());
        return request(() -> service.approve(id, ready.version(), ACTOR));
    }

    private TtlGovernanceTask start(TtlGovernanceTask task) {
        return request(() -> service.start(task.id(), task.version(), ACTOR, UUID.randomUUID().toString()));
    }

    @Test
    void approvalIsRequiredAndOnlyPersistentKeysInScopeChange() throws Exception {
        commands.set("eligible:one", "fixture");
        commands.set("eligible:changed", "fixture");
        commands.set("excluded", "fixture");
        commands.select(0);
        commands.set("eligible:one", "fixture");
        commands.select(db);
        var task = create("eligible:*", 100, 10000);
        assertEquals("GOVERNANCE_APPROVAL_REQUIRED", assertThrows(BusinessException.class,
                () -> start(task)).code());
        var approved = approve(task);
        assertEquals(-1L, commands.ttl("eligible:one"));
        assertEquals(2, service.latest(task.id()).orElseThrow().candidateKeys());
        commands.expire("eligible:changed", 3600);
        assertEquals("VERSION_CONFLICT", assertThrows(BusinessException.class, () -> start(task)).code());
        start(approved);
        drain();
        assertEquals(COMPLETED, service.get(task.id()).status());
        var runs = service.runs(task.id());
        assertEquals(2, runs.size());
        assertEquals(1, runs.getFirst().appliedKeys());
        assertEquals(1, runs.getFirst().skippedKeys());
        assertEquals(0, runs.getLast().appliedKeys());
        assertEquals(COMPLETED, service.checkpoints(task.id()).getFirst().status());
        assertTrue(commands.ttl("eligible:one") > 550 && commands.ttl("eligible:one") <= 600);
        assertTrue(commands.ttl("eligible:changed") > 3500);
        assertEquals(-1L, commands.ttl("excluded"));
        commands.select(0);
        assertEquals(-1L, commands.ttl("eligible:one"));
        var audit = jdbc.queryForList("SELECT action FROM audit_log WHERE resource_id=? AND operator_id=? ORDER BY id",
                String.class, task.id().toString(), ACTOR);
        assertEquals(List.of("TTL_GOVERNANCE_CREATE", "TTL_GOVERNANCE_DRY_RUN", "TTL_GOVERNANCE_APPROVE",
                "TTL_GOVERNANCE_START"), audit);
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM audit_log WHERE details_json IS NULL OR "
                + "CAST(details_json AS CHAR) REGEXP 'eligible|fixture'", Integer.class));
    }

    @Test
    void capStopsThePageAndReplayOfOldExecutionDoesNothing() throws Exception {
        for (int n = 0; n < 5; n++)
            commands.set("limited:" + n, "fixture");
        var task = create("limited:*", 2, 10000);
        var running = start(approve(task));
        drain();
        service.execute(task.id(), running.version(), RUNNING, false);
        var last = service.latest(task.id()).orElseThrow();
        assertEquals(COMPLETED, last.status());
        assertEquals(2, last.scannedKeys());
        assertEquals(2, last.appliedKeys());
        assertEquals(2, service.runs(task.id()).size());
        int modified = 0;
        for (int n = 0; n < 5; n++)
            if (commands.ttl("limited:" + n) > 0)
                modified++;
        assertEquals(2, modified);
    }

    @Test
    void failedCheckpointLeavesPartialEffectsAndRequiresANewApproval() throws Exception {
        commands.set("fault:one", "fixture");
        var task = approve(create("fault:*", 100, 10000));
        jdbc.execute("CREATE TRIGGER lab_checkpoint BEFORE INSERT ON ttl_governance_checkpoint "
                + "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected checkpoint failure'");
        try {
            start(task);
            drain();
        } finally {
            jdbc.execute("DROP TRIGGER lab_checkpoint");
        }
        var failed = service.get(task.id());
        assertEquals(FAILED, failed.status());
        var run = service.latest(task.id()).orElseThrow();
        assertEquals(FAILED, run.status());
        assertEquals("GOVERNANCE_FAILED", run.errorCode());
        assertTrue(service.checkpoints(task.id()).isEmpty());
        assertEquals(0, run.appliedKeys());
        assertTrue(commands.ttl("fault:one") > 550);
        service = instance();
        service.recoverInterrupted();
        assertEquals(FAILED, service.get(task.id()).status());
        assertThrows(BusinessException.class, () -> start(failed));
        commands.expire("fault:one", 3600);
        commands.set("fault:new", "fixture");
        start(approve(failed));
        drain();
        assertEquals(COMPLETED, service.get(task.id()).status());
        assertTrue(commands.ttl("fault:one") > 3500);
        assertTrue(commands.ttl("fault:new") > 550);
        assertEquals(1, service.latest(task.id()).orElseThrow().appliedKeys());
    }

    @Test
    void pauseResumesFromPersistedCursorAndKeepsTheRun() throws Exception {
        db = 2;
        commands.select(db);
        var seed = new HashMap<String, String>();
        for (int i = 0; i < 2400; i++)
            seed.put("pause:" + i, "fixture");
        commands.mset(seed);
        var task = create("pause:*", 5000, 1000);
        var running = start(approve(task));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            var latest = service.latest(task.id()).orElseThrow();
            if (latest.status() == RUNNING && latest.appliedKeys() > 0)
                break;
            Thread.sleep(25);
        }
        var paused = request(() -> service.pause(task.id(), running.version(), ACTOR));
        drain();
        var previous = service.latest(task.id()).orElseThrow();
        assertEquals(PAUSED, service.get(task.id()).status());
        assertNotEquals("0", service.checkpoints(task.id()).getFirst().cursor());
        assertTrue(previous.appliedKeys() > 0 && previous.appliedKeys() < seed.size());
        assertEquals("REQUEST_IN_PROGRESS", assertThrows(BusinessException.class, () -> start(paused)).code());
        // The queue barrier proved the old executor exited. Advance only the fixture heartbeat.
        assertEquals(1, jdbc.update("UPDATE ttl_governance_run SET heartbeat_at=NOW()-INTERVAL 20 SECOND WHERE id=?",
                previous.id()));
        service = instance();
        start(paused);
        drain();
        var resumed = service.latest(task.id()).orElseThrow();
        assertEquals(previous.id(), resumed.id());
        assertEquals(COMPLETED, resumed.status());
        assertEquals(seed.size(), resumed.appliedKeys());
        assertEquals(0, resumed.skippedKeys());
        assertEquals(COMPLETED, service.checkpoints(task.id()).getFirst().status());
        assertEquals(2400, commands.dbsize());
    }

    @Test
    void resetDuringPreflightFailsClosedAndManualRetryRequiresApproval() throws Exception {
        commands.set("reset:one", "fixture");
        var task = create("reset:*", 5, 10000);
        var normal = profiles;
        try (var listener = new java.net.ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"))) {
            listener.setSoTimeout(5000);
            profiles = id -> new RedisConnectionProfile(id, ClusterMode.STANDALONE,
                    List.of("127.0.0.1:" + listener.getLocalPort()), null, null, "NONE", null);
            service = instance();
            request(() -> service.dryRun(task.id(), task.version(), ACTOR, "reset"));
            try (var peer = listener.accept()) {
                peer.setSoLinger(true, 0);
            }
            drain();
        } finally {
            profiles = normal;
        }
        var failed = service.get(task.id());
        assertEquals(FAILED, failed.status());
        assertTrue(service.runs(task.id()).isEmpty());
        assertEquals(-1L, commands.ttl("reset:one"));
        service = instance();
        assertThrows(BusinessException.class, () -> start(failed));
        var approved = approve(failed);
        assertEquals(-1L, commands.ttl("reset:one"));
        start(approved);
        drain();
        assertEquals(COMPLETED, service.get(task.id()).status());
        assertTrue(commands.ttl("reset:one") > 550);
    }

    @Test
    void cancelledQueuedApplyCannotWriteOrReopenTheTask() throws Exception {
        commands.set("queued:one", "fixture");
        var task = approve(create("queued:*", 1, 10000));
        var release = new CountDownLatch(1);
        runner.submit("lab-block", () -> {
            try {
                release.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        try {
            var running = start(task);
            request(() -> service.cancel(task.id(), running.version(), ACTOR));
        } finally {
            release.countDown();
        }
        drain();
        assertEquals(CANCELLED, service.get(task.id()).status());
        assertEquals(1, service.runs(task.id()).size());
        assertEquals(-1L, commands.ttl("queued:one"));
    }

    @Test
    void lostExecutorCannotRestartAStaleRun() {
        commands.set("stale:one", "fixture");
        var task = create("stale:*", 1, 10000);
        // Crash fixture: persist the last recorded state without dispatching a runnable.
        assertEquals(1, jdbc.update("UPDATE ttl_governance_task SET status='RUNNING',"
                + "approval_status='APPROVED',version=version+1 WHERE id=?", task.id()));
        var interrupted = service.get(task.id());
        jdbc.update("INSERT INTO ttl_governance_run(task_id,run_no,status,heartbeat_at) "
                + "VALUES(?,'lab-lost','RUNNING',NOW()-INTERVAL 11 MINUTE)", task.id());
        long run = service.latest(task.id()).orElseThrow().id();
        jdbc.update("INSERT INTO ttl_governance_checkpoint(run_id,shard_id,cursor_value,status)"
                + " VALUES(?,'default','22','RUNNING')", run);
        service = instance();
        service.recoverInterrupted();
        service.recoverInterrupted();
        service.execute(task.id(), interrupted.version(), RUNNING, true);
        assertEquals(FAILED, service.get(task.id()).status());
        assertEquals("GOVERNANCE_EXECUTOR_LOST", service.latest(task.id()).orElseThrow().errorCode());
        assertEquals(FAILED, service.checkpoints(task.id()).getFirst().status());
        assertEquals(1, service.runs(task.id()).size());
        assertEquals(-1L, commands.ttl("stale:one"));
    }

    private CleanupGovernanceTask approvedCleanup(String pattern) throws InterruptedException {
        var task = request(() -> cleanup.create(1, db, pattern, 10, 10000, ACTOR));
        request(() -> cleanup.dryRun(task.id(), task.version(), ACTOR, UUID.randomUUID().toString()));
        drain();
        var ready = cleanup.get(task.id());
        assertEquals(AWAITING_APPROVAL, ready.status());
        return request(() -> cleanup.approve(task.id(), ready.version(), ACTOR, "lab approval"));
    }

    private static void meet(CyclicBarrier barrier) {
        try {
            barrier.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (BrokenBarrierException | TimeoutException e) {
            throw new IllegalStateException(e);
        }
    }

    private record Attempt(long version, Supplier<Long> start, Supplier<Long> affected) {
    }

    private Attempt prepare(boolean delete, String pattern) throws InterruptedException {
        if (delete) {
            var task = approvedCleanup(pattern);
            return new Attempt(task.version(),
                    () -> cleanup.start(task.id(), task.version(), ACTOR, UUID.randomUUID().toString()).version(),
                    () -> {
                        assertEquals(COMPLETED, cleanup.get(task.id()).status());
                        assertEquals(2, cleanup.runs(task.id()).size());
                        return cleanup.latest(task.id()).orElseThrow().deletedKeys();
                    });
        }
        var task = approve(create(pattern, 10, 10000));
        return new Attempt(task.version(),
                () -> service.start(task.id(), task.version(), ACTOR, UUID.randomUUID().toString()).version(),
                () -> {
                    assertEquals(COMPLETED, service.get(task.id()).status());
                    assertEquals(2, service.runs(task.id()).size());
                    return service.latest(task.id()).orElseThrow().appliedKeys();
                });
    }

    private void beforeWrite(CyclicBarrier... barriers) {
        var delegate = org.mockito.AdditionalAnswers.delegatesTo(adapter);
        org.mockito.stubbing.Answer<Object> gated = call -> {
            for (var barrier : barriers)
                meet(barrier);
            return delegate.answer(call);
        };
        doAnswer(gated).when(writes).applyTtlIfUnchangedBatch(eq(1L), eq(db), anyList(), eq(-1L), eq(600L));
        doAnswer(gated).when(writes).unlinkIfPresentBatch(eq(1L), eq(db), anyList());
    }

    private int starts() {
        return jdbc.queryForObject("SELECT COUNT(*) FROM audit_log WHERE action IN "
                + "('CLEANUP_GOVERNANCE_START','TTL_GOVERNANCE_START')", Integer.class);
    }

    // D1 characterization. Force both transactions past the idle check before either commits.
    @ParameterizedTest
    @CsvSource({"false,false", "true,true", "false,true"})
    void concurrentRequestsShareOneCandidate(boolean leftDelete, boolean rightDelete) throws Exception {
        String key = "race:" + leftDelete + rightDelete;
        commands.set(key, "fixture");
        var attempts = List.of(prepare(leftDelete, key), prepare(rightDelete, key));
        int before = starts();
        runner.destroy();
        runner = new LocalJobRunner(2, 4);
        service = instance();
        var commit = new CyclicBarrier(2);
        var write = new CyclicBarrier(2);
        beforeWrite(write);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var futures = attempts.stream().map(attempt -> pool.submit(() -> request(() -> {
                long version = attempt.start().get();
                meet(commit);
                return version;
            }))).toList();
            for (int i = 0; i < 2; i++)
                assertEquals(attempts.get(i).version() + 1, futures.get(i).get(15, TimeUnit.SECONDS));
        }
        var finished = new CyclicBarrier(3);
        runner.submit("lab-barrier", () -> meet(finished));
        runner.submit("lab-barrier", () -> meet(finished));
        meet(finished);
        assertEquals(2, starts() - before);
        long left = attempts.getFirst().affected().get();
        long right = attempts.getLast().affected().get();
        System.out.printf("lab cleanup=%b/%b approved=%d/%d starts=2 affected=%d/%d%n",
                leftDelete, rightDelete, attempts.getFirst().version(), attempts.getLast().version(), left, right);
        if (leftDelete == rightDelete)
            assertEquals(1, left + right);
        else {
            assertEquals(1, right);
            assertTrue(left == 0 || left == 1);
        }
        if (rightDelete)
            assertEquals(-2L, commands.ttl(key));
        else
            assertTrue(commands.ttl(key) > 550);
    }

    @Test
    void cleanupCheckpointFailureAndStaleDeliveryCannotDeleteReplacement() throws Exception {
        commands.set("partial:one", "fixture");
        var task = approvedCleanup("partial:*");
        jdbc.execute("CREATE TRIGGER lab_cleanup BEFORE INSERT ON cleanup_governance_checkpoint "
                + "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected checkpoint failure'");
        CleanupGovernanceTask running;
        try {
            running = request(() -> cleanup.start(task.id(), task.version(), ACTOR, "lab"));
            drain();
        } finally {
            jdbc.execute("DROP TRIGGER lab_cleanup");
        }
        assertEquals(FAILED, cleanup.get(task.id()).status());
        assertEquals(0, cleanup.latest(task.id()).orElseThrow().deletedKeys());
        assertEquals(-2L, commands.ttl("partial:one"));
        commands.setex("partial:one", 3600, "replacement");
        service = instance();
        cleanup.recoverInterrupted();
        cleanup.execute(task.id(), running.version(), RUNNING, false);
        assertThrows(BusinessException.class, () -> request(() -> cleanup.start(task.id(),
                cleanup.get(task.id()).version(), ACTOR, "repeat")));
        assertEquals(2, cleanup.runs(task.id()).size());
        assertTrue(commands.ttl("partial:one") > 3500);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void businessChangesAfterScan(boolean delete) throws Exception {
        db = delete ? 5 : 4;
        commands.select(db);
        var keys = List.of("edit:value", "edit:ttl", "edit:reborn", "edit:missing");
        for (String key : keys)
            commands.set(key, "fixture");
        commands.set("outside", "fixture");
        var attempt = prepare(delete, "edit:*");
        var scanned = new CyclicBarrier(2);
        var modified = new CyclicBarrier(2);
        beforeWrite(scanned, modified);
        request(attempt.start());
        meet(scanned);
        commands.set("edit:value", "changed");
        assertTrue(commands.expire("edit:ttl", 3600));
        assertEquals(2L, commands.del("edit:reborn", "edit:missing"));
        commands.set("edit:reborn", "replacement");
        meet(modified);
        drain();
        long affected = attempt.affected().get();
        assertEquals(-2L, commands.ttl("edit:missing"));
        assertEquals(-1L, commands.ttl("outside"));
        if (delete) {
            assertEquals(affected, keys.stream().filter(k -> commands.ttl(k) == -2).count() - 1);
        } else {
            assertTrue(commands.ttl("edit:ttl") > 3500);
            assertTrue("changed".equals(commands.get("edit:value")));
            assertTrue("replacement".equals(commands.get("edit:reborn")));
            assertEquals(affected, keys.stream().filter(k -> commands.ttl(k) > 0).count() - 1);
        }
        // Report D4 behavior without treating deletion of a new generation as required.
        System.out.printf("lab cleanup=%b affected=%d changedTTL=%d businessTTL=%d rebuiltTTL=%d%n",
                delete, affected, commands.ttl("edit:value"), commands.ttl("edit:ttl"), commands.ttl("edit:reborn"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void repeatedStartAtControllerCannotTouchRebuiltKey(boolean delete) throws Exception {
        String key = "api:" + delete;
        commands.set(key, "fixture");
        var idempotency = new IdempotencyService(
                new MyBatisIdempotencyRepository(sql.getMapper(IdempotencyMapper.class)));
        var mvc = MockMvcBuilders.standaloneSetup(new TtlGovernanceController(service, idempotency),
                new CleanupGovernanceController(cleanup, idempotency)).build();
        long id;
        long version;
        if (delete) {
            var task = approvedCleanup(key);
            id = task.id();
            version = task.version();
        } else {
            var task = approve(create(key, 1, 10000));
            id = task.id();
            version = task.version();
        }
        String url = "/api/v1/" + (delete ? "cleanup" : "ttl") + "-governance-tasks/" + id + "/start";
        String token = UUID.randomUUID().toString();
        int before = starts();
        for (int n = 0; n < 2; n++) {
            tx.executeWithoutResult(status -> {
                try {
                    mvc.perform(post(url).principal(() -> ACTOR).header("If-Match", version)
                            .header("Idempotency-Key", token)).andExpect(status().isOk());
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
            drain();
            assertEquals(1, starts() - before);
            assertEquals(2, delete ? cleanup.runs(id).size() : service.runs(id).size());
            if (n == 0) {
                if (delete)
                    assertEquals(-2L, commands.ttl(key));
                else
                    assertTrue(commands.ttl(key) > 550);
                commands.set(key, "replacement");
            } else
                assertEquals(-1L, commands.ttl(key));
        }
    }

    @Test
    void cleanupPausedBeforeDispatchCanResumeOnce() throws Exception {
        commands.set("hold:one", "fixture");
        var task = approvedCleanup("hold:*");
        var release = new CyclicBarrier(2);
        runner.submit("lab-block", () -> meet(release));
        var running = request(() -> cleanup.start(task.id(), task.version(), ACTOR, "initial"));
        var paused = request(() -> cleanup.pause(task.id(), running.version(), ACTOR));
        meet(release);
        drain();
        assertEquals(PAUSED, cleanup.get(task.id()).status());
        assertEquals(1, cleanup.runs(task.id()).size());
        assertEquals(-1L, commands.ttl("hold:one"));
        request(() -> cleanup.start(task.id(), paused.version(), ACTOR, "resume"));
        drain();
        assertEquals(COMPLETED, cleanup.get(task.id()).status());
        assertEquals(2, cleanup.runs(task.id()).size());
        assertEquals(1, cleanup.latest(task.id()).orElseThrow().deletedKeys());
        assertEquals(-2L, commands.ttl("hold:one"));
    }
}
