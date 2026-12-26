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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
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
        connectDatabase(true);
    }

    private static void connectDatabase(boolean initialize) {
        String name = System.getenv("LAB_DB");
        assertTrue(name.matches("lab[a-f0-9]{20}"));
        int port = Integer.parseInt(System.getenv("LAB_SQL_PORT"));
        var ds = new DriverManagerDataSource("jdbc:mysql://127.0.0.1:" + port + "/" + name
                + "?connectTimeout=3000&socketTimeout=5000", name, System.getenv("LAB_DB_AUTH"));
        jdbc = new JdbcTemplate(ds);
        assertEquals(name, jdbc.queryForObject("SELECT DATABASE()", String.class));
        if (initialize) {
            assertEquals(0, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()", Integer.class));
            var flyway = org.flywaydb.core.Flyway.configure().dataSource(ds).load();
            flyway.migrate();
            flyway.validate();
            assertEquals("56", flyway.info().current().getVersion().toString());
        }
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
                new BoundedDistributionRedis(profiles), mock(AlertService.class), tx.getTransactionManager(),
                new JdbcGovernanceWriter(jdbc, tx.getTransactionManager()));
        return new TtlGovernanceService(new MyBatisTtlGovernanceRepository(sql.getMapper(TtlGovernanceMapper.class)),
                clusters, audits, runner, writes, new BoundedDistributionRedis(profiles), mock(AlertService.class),
                tx.getTransactionManager(), new JdbcGovernanceWriter(jdbc, tx.getTransactionManager()));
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

    private static final String NAME = CleanupGovernanceTask.KEY_NAME;
    private static final String RISK = CleanupGovernanceTask.NAME_RISK;
    private static final String CONSENT = "\"mode\":\"KEY_NAME\",\"acceptedRisk\":\"DELETE_CHANGED_OR_RECREATED_V1\"";

    private com.fasterxml.jackson.databind.JsonNode postCleanup(String path, long version, String token, String body,
            int expected) {
        var mvc = MockMvcBuilders.standaloneSetup(new CleanupGovernanceController(cleanup,
                new IdempotencyService(new MyBatisIdempotencyRepository(sql.getMapper(IdempotencyMapper.class)))))
                .setControllerAdvice(new io.github.susongyan.redisops.platform.api.GlobalExceptionHandler()).build();
        return tx.execute(transaction -> {
            try {
                var response = mvc.perform(post("/api/v1/cleanup-governance-tasks" + path).principal(() -> ACTOR)
                        .header("If-Match", version).header("Idempotency-Key", token)
                        .contentType("application/json").content(body)).andExpect(status().is(expected)).andReturn()
                        .getResponse();
                if (expected >= 400)
                    transaction.setRollbackOnly();
                return new ObjectMapper().readTree(response.getContentAsByteArray());
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
    }

    @Test
    void defaultStrictAndHistoricalGrantsNeverAuthorizeNameDeletion() throws Exception {
        db = 15;
        commands.select(db);
        commands.set("identity:same", "old");
        commands.set("identity:different", "old");
        String body = "{\"clusterId\":1,\"databaseNo\":15,\"includePattern\":\"identity:*\",\"impactLimit\":2}";
        var created = postCleanup("", 0, "create-default", body, 201).required("data");
        assertEquals("STRICT", created.required("mode").asText());
        long id = created.required("id").asLong();
        assertEquals("IDEMPOTENCY_CONFLICT",
                postCleanup("", 0, "create-default", body.replace("{", "{\"mode\":\"KEY_NAME\","), 409).required("code")
                        .asText());
        String path = "/" + id + "/";
        String skip = "{" + CONSENT + ",\"confirmed\":true,\"reason\":\"lab\"}";
        assertEquals("CLEANUP_IDENTITY_UNAVAILABLE",
                postCleanup(path + "skip-dry-run-and-start", 0, "strict-skip", skip, 400).required("code").asText());
        postCleanup(path + "dry-run", 0, "strict-read", "{}", 200);
        drain();
        var ready = cleanup.get(id);
        assertEquals(AWAITING_APPROVAL, ready.status());
        assertEquals(2, cleanup.latest(id).orElseThrow().candidateKeys());
        commands.del("identity:same", "identity:different");
        commands.set("identity:same", "old");
        commands.set("identity:different", "new");
        postCleanup(path + "approve", ready.version(), "strict-approve", "{" + CONSENT + ",\"note\":\"lab\"}", 400);
        for (String state : List.of("APPROVED", "PAUSED")) {
            jdbc.update("UPDATE cleanup_governance_task SET status=?,approval_status='APPROVED' WHERE id=?", state, id);
            assertEquals("CLEANUP_IDENTITY_UNAVAILABLE",
                    postCleanup(path + "start", ready.version(), "strict-" + state, "{" + CONSENT + "}", 400)
                            .required("code").asText());
        }
        jdbc.update("UPDATE cleanup_governance_task SET status='RUNNING' WHERE id=?", id);
        jdbc.update(
                "INSERT INTO governance_writer(cluster_id,database_no,kind,task_id,task_version,phase) VALUES(1,15,'CLEANUP',?,?,'QUEUED')",
                id, ready.version());
        assertThrows(IllegalStateException.class, () -> cleanup.execute(id, ready.version(), RUNNING, false));
        cleanup.recoverInterrupted();
        assertEquals(FAILED, cleanup.get(id).status());
        assertLedger(id, 0, 0, 0);
        assertEquals("old", commands.get("identity:same"));
        assertEquals("new", commands.get("identity:different"));
        verify(writes, never()).unlinkIfPresentBatch(anyLong(), anyInt(), anyList());
    }

    @Test
    void nameApprovalIsBoundToTaskVersionRiskAndRequest() throws Exception {
        db = 15;
        commands.select(db);
        commands.set("approved-only", "old");
        var task = postCleanup("", 0, "create-name",
                "{\"clusterId\":1,\"databaseNo\":15,\"includePattern\":\"approved-only\",\"impactLimit\":1,\"mode\":\"KEY_NAME\"}",
                201).required("data");
        long id = task.required("id").asLong();
        String path = "/" + id + "/";
        postCleanup(path + "dry-run", 0, "name-read", "{}", 200);
        drain();
        long version = cleanup.get(id).version();
        String approval = "{" + CONSENT + ",\"note\":\"lab\"}";
        postCleanup(path + "approve", version, "no-risk", "{\"mode\":\"KEY_NAME\",\"note\":\"lab\"}", 400);
        postCleanup(path + "approve", version, "bad-risk", approval.replace("_V1", "_V0"), 400);
        postCleanup(path + "approve", version, "approve-name", approval, 200);
        postCleanup(path + "approve", version, "approve-name", approval.replace("lab", "other"), 409);
        var approved = cleanup.get(id);
        assertTrue(approved.allowsNameDeletion());
        assertEquals(1, jdbc.queryForObject(
                "SELECT COUNT(*) FROM audit_log WHERE resource_id=? AND action='CLEANUP_GOVERNANCE_APPROVE' AND CAST(details_json AS CHAR) LIKE '%KEY_NAME%' AND CAST(details_json AS CHAR) LIKE '%DELETE_CHANGED_OR_RECREATED_V1%'",
                Integer.class, Long.toString(id)));
        assertThrows(org.springframework.dao.DataAccessException.class,
                () -> jdbc.update("UPDATE cleanup_governance_task SET cleanup_mode='STRICT' WHERE id=?", id));
        postCleanup(path + "start", approved.version(), "bad-mode", "{" + CONSENT.replace("KEY_NAME", "STRICT") + "}",
                400);
        postCleanup(path + "start", version, "stale", "{" + CONSENT + "}", 400);
        postCleanup(path + "start", approved.version(), "old-client", "{}", 400);
        assertEquals("old", commands.get("approved-only"));
        commands.del("approved-only");
        commands.set("approved-only", "old");
        var barrier = new CyclicBarrier(2);
        try (var pool = Executors.newFixedThreadPool(2)) {
            Callable<Long> start = () -> {
                meet(barrier);
                return postCleanup(path + "start", approved.version(), "concurrent-name", "{" + CONSENT + "}", 200)
                        .at("/data/id").asLong();
            };
            var first = pool.submit(start);
            var second = pool.submit(start);
            assertEquals(id, first.get(15, TimeUnit.SECONDS));
            assertEquals(id, second.get(15, TimeUnit.SECONDS));
        }
        drain();
        assertEquals(0L, commands.exists("approved-only"));
        assertLedger(id, 1, 0, 0);
        assertEquals(2, cleanup.runs(id).size());
        verify(writes, times(1)).unlinkIfPresentBatch(eq(1L), eq(db), anyList());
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
        var audit = jdbc.queryForList(
                "SELECT action FROM audit_log WHERE resource_type='TTL_GOVERNANCE' AND resource_id=? AND operator_id=? ORDER BY id",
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
        return approvedCleanup(pattern, 10);
    }
    private CleanupGovernanceTask approvedCleanup(String pattern, long limit) throws InterruptedException {
        var task = request(() -> cleanup.create(1, db, pattern, limit, 10000, ACTOR, CleanupGovernanceTask.KEY_NAME));
        request(() -> cleanup.dryRun(task.id(), task.version(), ACTOR, UUID.randomUUID().toString()));
        drain();
        var ready = cleanup.get(task.id());
        assertEquals(AWAITING_APPROVAL, ready.status());
        return request(() -> cleanup.approve(task.id(), ready.version(), ACTOR, "lab approval",
                CleanupGovernanceTask.KEY_NAME, CleanupGovernanceTask.NAME_RISK));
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
                    () -> cleanup.start(task.id(), task.version(), ACTOR, UUID.randomUUID().toString(),
                            CleanupGovernanceTask.KEY_NAME, CleanupGovernanceTask.NAME_RISK).version(),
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

    // Both transactions enter start together. Keep the winner queued until the loser has returned.
    @ParameterizedTest
    @CsvSource({"false,false", "true,true", "false,true"})
    void concurrentRequestsShareOneCandidate(boolean leftDelete, boolean rightDelete) throws Exception {
        String key = "race:" + leftDelete + rightDelete;
        commands.set(key, "fixture");
        var attempts = List.of(prepare(leftDelete, key), prepare(rightDelete, key));
        int before = starts();
        var enter = new CyclicBarrier(2);
        var release = new CyclicBarrier(2);
        runner.submit("freeze", () -> meet(release));
        int winner;
        try (var pool = Executors.newFixedThreadPool(2)) {
            var futures = attempts.stream().map(attempt -> pool.submit(() -> {
                try {
                    long version = request(() -> {
                        meet(enter);
                        return attempt.start().get();
                    });
                    assertEquals(attempt.version() + 1, version);
                    return true;
                } catch (BusinessException denied) {
                    assertTrue(Set.of("GOVERNANCE_CLUSTER_BUSY", "CLEANUP_CLUSTER_BUSY").contains(denied.code()));
                    return false;
                }
            })).toList();
            boolean left = futures.getFirst().get(15, TimeUnit.SECONDS);
            boolean right = futures.getLast().get(15, TimeUnit.SECONDS);
            System.out.printf("lab cleanup=%b/%b admitted=%b/%b audits=%d%n", leftDelete, rightDelete, left, right,
                    starts() - before);
            assertNotEquals(left, right, "one writer per asset and DB");
            assertEquals(1, starts() - before);
            winner = left ? 0 : 1;
        } finally {
            meet(release);
            drain();
        }
        assertEquals(1L, attempts.get(winner).affected().get());
        if (winner == 0 ? leftDelete : rightDelete)
            assertEquals(-2L, commands.ttl(key));
        else
            assertTrue(commands.ttl(key) > 550);
    }

    @Test
    void cleanupCheckpointFailureAndStaleDeliveryCannotDeleteReplacement() throws Exception {
        commands.set("partial:one", "fixture");
        var task = approvedCleanup("partial:*", 1);
        jdbc.execute("CREATE TRIGGER lab_cleanup BEFORE INSERT ON cleanup_governance_checkpoint "
                + "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected checkpoint failure'");
        CleanupGovernanceTask running;
        try {
            running = request(() -> cleanup.start(task.id(), task.version(), ACTOR, "lab",
                    CleanupGovernanceTask.KEY_NAME, CleanupGovernanceTask.NAME_RISK));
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
                cleanup.get(task.id()).version(), ACTOR, "repeat", CleanupGovernanceTask.KEY_NAME,
                CleanupGovernanceTask.NAME_RISK)));
        assertEquals(2, cleanup.runs(task.id()).size());
        assertTrue(commands.ttl("partial:one") > 3500);
        assertLedger(task.id(), 1, 0, 0);
        var failed = cleanup.get(task.id());
        request(() -> cleanup.dryRun(failed.id(), failed.version(), ACTOR, "repeat-preflight"));
        drain();
        var ready = cleanup.get(task.id());
        var approved = request(() -> cleanup.approve(ready.id(), ready.version(), ACTOR, "review",
                CleanupGovernanceTask.KEY_NAME, CleanupGovernanceTask.NAME_RISK));
        assertEquals("CLEANUP_REVIEW_REQUIRED", assertThrows(BusinessException.class,
                () -> request(() -> cleanup.start(task.id(), approved.version(), ACTOR, "retry",
                        CleanupGovernanceTask.KEY_NAME, CleanupGovernanceTask.NAME_RISK)))
                .code());
        assertEquals(APPROVED, cleanup.get(task.id()).status());
        assertTrue(commands.ttl("partial:one") > 3500);
        assertLedger(task.id(), 1, 0, 0);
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
            assertEquals(3, affected);
            assertEquals(affected, keys.stream().filter(k -> commands.ttl(k) == -2).count() - 1);
        } else {
            assertTrue(commands.ttl("edit:ttl") > 3500);
            assertEquals(2, affected);
            assertTrue(commands.ttl("edit:value") > 550);
            assertTrue(commands.ttl("edit:reborn") > 550);
            assertTrue("changed".equals(commands.get("edit:value")));
            assertTrue("replacement".equals(commands.get("edit:reborn")));
            assertEquals(affected, keys.stream().filter(k -> commands.ttl(k) > 0).count() - 1);
        }
        System.out.printf("lab cleanup=%b affected=%d changedTTL=%d businessTTL=%d rebuiltTTL=%d%n",
                delete, affected, commands.ttl("edit:value"), commands.ttl("edit:ttl"), commands.ttl("edit:reborn"));
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void repeatedStartAtControllerCannotTouchRebuiltKey(boolean delete, boolean skip) throws Exception {
        String key = "api:" + delete + skip;
        commands.set(key, "fixture");
        var idempotency = new IdempotencyService(
                new MyBatisIdempotencyRepository(sql.getMapper(IdempotencyMapper.class)));
        var mvc = MockMvcBuilders.standaloneSetup(new TtlGovernanceController(service, idempotency),
                new CleanupGovernanceController(cleanup, idempotency)).build();
        long id;
        long version;
        if (delete) {
            var task = skip
                    ? request(() -> cleanup.create(1, db, key, 1, 10000, ACTOR, CleanupGovernanceTask.KEY_NAME))
                    : approvedCleanup(key);
            id = task.id();
            version = task.version();
        } else {
            var task = skip ? create(key, 1, 10000) : approve(create(key, 1, 10000));
            id = task.id();
            version = task.version();
        }
        String url = "/api/v1/" + (delete ? "cleanup" : "ttl") + "-governance-tasks/" + id
                + (skip ? "/skip-dry-run-and-start" : "/start");
        String token = UUID.randomUUID().toString();
        int before = starts();
        for (int n = 0; n < 2; n++) {
            tx.executeWithoutResult(status -> {
                try {
                    var postRequest = post(url).principal(() -> ACTOR).header("If-Match", version)
                            .header("Idempotency-Key", token);
                    if (delete)
                        postRequest.contentType("application/json")
                                .content("{\"mode\":\"KEY_NAME\",\"acceptedRisk\":\"DELETE_CHANGED_OR_RECREATED_V1\""
                                        + (skip ? ",\"reason\":\"lab confirmed\",\"confirmed\":true" : "") + "}");
                    else if (skip)
                        postRequest.contentType("application/json")
                                .content("{\"reason\":\"lab confirmed\",\"confirmed\":true}");
                    mvc.perform(postRequest).andExpect(status().isOk());
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
            drain();
            assertEquals(1, starts() - before);
            assertEquals(skip ? 1 : 2, delete ? cleanup.runs(id).size() : service.runs(id).size());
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
        var running = request(() -> cleanup.start(task.id(), task.version(), ACTOR, "initial",
                CleanupGovernanceTask.KEY_NAME, CleanupGovernanceTask.NAME_RISK));
        var paused = request(() -> cleanup.pause(task.id(), running.version(), ACTOR));
        meet(release);
        drain();
        assertEquals(PAUSED, cleanup.get(task.id()).status());
        assertEquals(1, cleanup.runs(task.id()).size());
        assertEquals(-1L, commands.ttl("hold:one"));
        request(() -> cleanup.start(task.id(), paused.version(), ACTOR, "resume", CleanupGovernanceTask.KEY_NAME,
                CleanupGovernanceTask.NAME_RISK));
        drain();
        assertEquals(COMPLETED, cleanup.get(task.id()).status());
        assertEquals(2, cleanup.runs(task.id()).size());
        assertEquals(1, cleanup.latest(task.id()).orElseThrow().deletedKeys());
        assertEquals(-2L, commands.ttl("hold:one"));
    }

    private void assertLedger(long id, long confirmed, long unknown, long unaffected) {
        // DriverManagerDataSource outside any transaction opens a fresh connection.
        var amounts = jdbc.queryForObject(
                "SELECT confirmed_count,unknown_count,unaffected_count FROM cleanup_governance_task WHERE id=?",
                (rs, n) -> List.of(rs.getLong(1), rs.getLong(2), rs.getLong(3)), id);
        System.out.printf("lab ledger confirmed/unknown/unaffected=%s%n", amounts);
        assertEquals(List.of(confirmed, unknown, unaffected), amounts);
    }

    private String phase() {
        return jdbc.queryForObject("SELECT phase FROM governance_writer WHERE cluster_id=1 AND database_no=?",
                String.class, db);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void pauseOrCancelCannotFreeDispatchedPage(boolean cancel) throws Exception {
        db = cancel ? 6 : 7;
        commands.select(db);
        commands.set("blocked", "fixture");
        var task = approvedCleanup("blocked");
        var ttl = approve(create("blocked", 1, 10000));
        var skip = create("blocked", 1, 10000);
        var other = request(() -> cleanup.create(1, db, "blocked", 1, 10000, ACTOR, CleanupGovernanceTask.KEY_NAME));
        var entered = new CyclicBarrier(2);
        var release = new CyclicBarrier(2);
        beforeWrite(entered, release);
        var running = request(() -> cleanup.start(task.id(), task.version(), ACTOR, "initial",
                CleanupGovernanceTask.KEY_NAME, CleanupGovernanceTask.NAME_RISK));
        meet(entered);
        try {
            assertEquals("IN_FLIGHT", phase());
            assertLedger(task.id(), 0, 1, 0);
            var stopped = request(() -> cancel
                    ? cleanup.cancel(task.id(), running.version(), ACTOR)
                    : cleanup.pause(task.id(), running.version(), ACTOR));
            assertEquals(1, jdbc.update(
                    "UPDATE cleanup_governance_run SET heartbeat_at=NOW()-INTERVAL 11 MINUTE WHERE task_id=? AND status='RUNNING'",
                    task.id()));
            cleanup.recoverInterrupted();
            if (!cancel)
                assertEquals("CLEANUP_CLUSTER_BUSY", assertThrows(BusinessException.class,
                        () -> request(() -> cleanup.start(task.id(), stopped.version(), ACTOR, "resume",
                                CleanupGovernanceTask.KEY_NAME, CleanupGovernanceTask.NAME_RISK)))
                        .code());
            assertEquals("GOVERNANCE_CLUSTER_BUSY", assertThrows(BusinessException.class, () -> start(ttl)).code());
            assertEquals("GOVERNANCE_CLUSTER_BUSY", assertThrows(BusinessException.class,
                    () -> request(() -> service.skipDryRunAndStart(skip.id(), skip.version(), ACTOR, "lab confirmed",
                            "skip")))
                    .code());
            assertEquals("CLEANUP_CLUSTER_BUSY", assertThrows(BusinessException.class,
                    () -> request(() -> cleanup.skipDryRunAndStart(other.id(), other.version(), ACTOR, "lab confirmed",
                            "skip2", CleanupGovernanceTask.KEY_NAME, CleanupGovernanceTask.NAME_RISK)))
                    .code());
            assertEquals(CREATED, service.get(skip.id()).status());
            assertEquals(CREATED, cleanup.get(other.id()).status());
            cleanup.execute(task.id(), running.version(), RUNNING, false);
            assertEquals("IN_FLIGHT", phase());
            assertEquals(-1L, commands.ttl("blocked"));
        } finally {
            meet(release);
            drain();
        }
        assertLedger(task.id(), 1, 0, 0);
        assertEquals(-2L, commands.ttl("blocked"));
        assertEquals(cancel ? CANCELLED : PAUSED, cleanup.get(task.id()).status());
        commands.set("blocked", "replacement");
        doAnswer(org.mockito.AdditionalAnswers.delegatesTo(adapter)).when(writes).applyTtlIfUnchangedBatch(eq(1L),
                eq(db), anyList(), eq(-1L), eq(600L));
        start(ttl);
        drain();
        assertTrue(commands.ttl("blocked") > 550);
    }

    // Run a second Platform service JVM with the same private DB and Redis. No Boot or discovery.
    public static void main(String[] args) throws Exception {
        var child = new TtlGovernanceLabTest();
        child.db = 8;
        child.connectToChild();
        connectDatabase(false);
        child.setup();
        long id = Long.parseLong(args[0]);
        var task = child.cleanup.get(id);
        assertEquals(8, task.databaseNo());
        assertEquals(APPROVED, task.status());
        doAnswer(call -> {
            var reply = child.adapter.unlinkIfPresentBatch(1, 8, call.getArgument(2));
            // Simulate death after Redis confirmation but before the application can persist it.
            new CountDownLatch(1).await(40, TimeUnit.SECONDS);
            return reply;
        }).when(child.writes).unlinkIfPresentBatch(eq(1L), eq(8), anyList());
        child.request(() -> child.cleanup.start(id, task.version(), ACTOR, "child", CleanupGovernanceTask.KEY_NAME,
                CleanupGovernanceTask.NAME_RISK));
        child.drain();
    }

    @Test
    void killedWriterBlocksAnotherJvmEvenAfterRecovery() throws Exception {
        db = 8;
        commands.select(db);
        commands.set("kill", "fixture");
        var task = approvedCleanup("kill", 1);
        var ttl = approve(create("kill", 1, 10000));
        var process = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-cp",
                System.getProperty("surefire.test.class.path"), getClass().getName(), task.id().toString())
                .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        try {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (commands.ttl("kill") != -2) {
                assertTrue(process.isAlive() && System.nanoTime() < until, "second JVM did not reach UNLINK");
                Thread.sleep(25);
            }
            assertEquals("IN_FLIGHT", phase());
            assertLedger(task.id(), 0, 1, 0);
            assertEquals("GOVERNANCE_CLUSTER_BUSY", assertThrows(BusinessException.class, () -> start(ttl)).code());
            var read = approve(create("kill", 1, 10000));
            assertEquals(APPROVED, read.status());
            // Same asset, different logical database may write concurrently.
            db = 9;
            commands.select(db);
            commands.set("kill", "fixture");
            var other = create("kill", 1, 10000);
            request(() -> service.skipDryRunAndStart(other.id(), other.version(), ACTOR, "lab confirmed",
                    "independent"));
            drain();
            assertTrue(commands.ttl("kill") > 550);
            db = 8;
            commands.select(db);
        } finally {
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));
        }
        assertNotEquals(0, process.exitValue());
        commands.set("kill", "replacement");
        assertEquals(1, jdbc.update(
                "UPDATE cleanup_governance_run SET heartbeat_at=NOW()-INTERVAL 11 MINUTE WHERE task_id=? AND status='RUNNING'",
                task.id()));
        service = instance();
        cleanup.recoverInterrupted();
        cleanup.recoverInterrupted();
        assertEquals(FAILED, cleanup.get(task.id()).status());
        assertEquals("GOVERNANCE_EXECUTOR_LOST", cleanup.latest(task.id()).orElseThrow().errorCode());
        cleanup.execute(task.id(), task.version() + 1, RUNNING, false);
        assertEquals("IN_FLIGHT", phase());
        assertLedger(task.id(), 0, 1, 0);
        assertEquals("GOVERNANCE_CLUSTER_BUSY", assertThrows(BusinessException.class, () -> start(ttl)).code());
        assertEquals(-1L, commands.ttl("kill"));
        System.out.println("lab child JVM killed after UNLINK; DB 9 admitted, DB 8 still blocked");
    }

    @Test
    void loseSecondUnlinkReplyAfterRedisExecutedBoth() throws Exception {
        db = 10;
        commands.select(db);
        commands.set("loss:1", "fixture");
        commands.set("loss:2", "fixture");
        var task = approvedCleanup("loss:*", 2);
        var competitor = approve(create("loss:*", 2, 10000));
        var loopback = java.net.InetAddress.getByName("127.0.0.1");
        try (var listener = new java.net.ServerSocket(0, 1, loopback);
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            listener.setSoTimeout(8000);
            var fault = pool.submit(() -> {
                try (var client = listener.accept();
                        var server = new java.net.Socket(loopback, Integer.parseInt(System.getenv("LAB_REDIS_PORT")))) {
                    server.setSoTimeout(8000);
                    client.setSoTimeout(8000);
                    // Relay the handshake unmodified. After the first UNLINK command, keep its
                    // integer reply, consume the second successful reply locally and close.
                    var unlink = new java.util.concurrent.atomic.AtomicBoolean();
                    pool.submit(() -> {
                        var input = client.getInputStream();
                        var output = server.getOutputStream();
                        byte[] marker = "UNLINK\r\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
                        int pos = 0;
                        for (int c; (c = input.read()) != -1;) {
                            if (c == marker[pos]) {
                                if (++pos == marker.length) {
                                    unlink.set(true);
                                    pos = 0;
                                }
                            } else
                                pos = 0;
                            output.write(c);
                        }
                        return null;
                    });
                    var in = server.getInputStream();
                    var out = client.getOutputStream();
                    int successes = 0;
                    for (int c; (c = in.read()) != -1;) {
                        if (unlink.get() && c == ':') {
                            var suffix = in.readNBytes(3);
                            assertArrayEquals(new byte[]{'1', '\r', '\n'}, suffix);
                            if (++successes == 2) {
                                client.shutdownOutput();
                                return successes;
                            }
                            out.write(c);
                            out.write(suffix);
                        } else
                            out.write(c);
                    }
                    throw new IllegalStateException("fixture closed early");
                }
            });
            var intercepted = new io.github.susongyan.redisops.platform.infrastructure.redis.LettuceRedisValidationAdapter(
                    id -> new RedisConnectionProfile(id, ClusterMode.STANDALONE,
                            List.of("127.0.0.1:" + listener.getLocalPort()),
                            null, null, "PASSWORD", System.getenv("LAB_REDIS_AUTH").toCharArray()));
            try {
                doAnswer(org.mockito.AdditionalAnswers.delegatesTo(intercepted)).when(writes)
                        .unlinkIfPresentBatch(eq(1L), eq(db), anyList());
                request(() -> cleanup.start(task.id(), task.version(), ACTOR, "loss", CleanupGovernanceTask.KEY_NAME,
                        CleanupGovernanceTask.NAME_RISK));
                assertEquals(2, fault.get(12, TimeUnit.SECONDS));
                drain();
            } finally {
                intercepted.shutdown();
            }
        }
        assertEquals(-2L, commands.ttl("loss:1"));
        assertEquals(-2L, commands.ttl("loss:2"));
        assertEquals(FAILED, cleanup.get(task.id()).status());
        assertEquals("CLEANUP_UNKNOWN_RESULT", cleanup.latest(task.id()).orElseThrow().errorCode());
        assertLedger(task.id(), 1, 1, 0);
        assertEquals("UNCERTAIN", phase());
        var mvc = MockMvcBuilders.standaloneSetup(new CleanupGovernanceController(cleanup,
                new IdempotencyService(new MyBatisIdempotencyRepository(sql.getMapper(IdempotencyMapper.class)))))
                .build();
        var result = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get(
                "/api/v1/cleanup-governance-tasks/" + task.id()).principal(() -> ACTOR))
                .andExpect(status().isOk()).andReturn();
        var impact = new ObjectMapper().readTree(result.getResponse().getContentAsByteArray()).at("/data/impact");
        assertEquals(1, impact.required("confirmed").asLong());
        assertEquals(1, impact.required("unknown").asLong());
        assertEquals(0, impact.required("unaffected").asLong());
        assertEquals(0, impact.required("unsent").asLong());
        commands.set("loss:1", "fixture");
        var next = request(() -> cleanup.create(1, db, "loss:*", 2, 10000, ACTOR, NAME));
        assertEquals("CLEANUP_CLUSTER_BUSY", assertThrows(BusinessException.class,
                () -> request(() -> cleanup.skipDryRunAndStart(next.id(), 0, ACTOR, "lab", "again", NAME, RISK)))
                .code());
        service = instance();
        cleanup.recoverInterrupted();
        cleanup.execute(task.id(), task.version() + 1, RUNNING, false);
        assertEquals("GOVERNANCE_CLUSTER_BUSY", assertThrows(BusinessException.class, () -> start(competitor)).code());
        assertEquals(-1L, commands.ttl("loss:1"));
        assertLedger(task.id(), 1, 1, 0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void lateReplyCannotReopenRunAfterRecovery(boolean delete) throws Exception {
        db = delete ? 11 : 12;
        commands.select(db);
        commands.set("late", "fixture");
        var task = prepare(delete, "late");
        var barrier = new CyclicBarrier(2);
        var release = new CyclicBarrier(2);
        org.mockito.stubbing.Answer<Object> delayed = call -> {
            var result = org.mockito.AdditionalAnswers.delegatesTo(adapter).answer(call);
            meet(barrier);
            meet(release);
            return result;
        };
        doAnswer(delayed).when(writes).applyTtlIfUnchangedBatch(eq(1L), eq(db), anyList(), eq(-1L), eq(600L));
        doAnswer(delayed).when(writes).unlinkIfPresentBatch(eq(1L), eq(db), anyList());
        request(task.start());
        meet(barrier);
        String table = delete ? "cleanup_governance_run" : "ttl_governance_run";
        long taskId = jdbc.queryForObject("SELECT task_id FROM governance_writer WHERE cluster_id=1 AND database_no=?",
                Long.class, db);
        try {
            assertEquals(1,
                    jdbc.update(
                            "UPDATE " + table
                                    + " SET heartbeat_at=NOW()-INTERVAL 11 MINUTE WHERE task_id=? AND status='RUNNING'",
                            taskId));
            if (delete)
                cleanup.recoverInterrupted();
            else
                service.recoverInterrupted();
            assertEquals("IN_FLIGHT", phase());
        } finally {
            meet(release);
            drain();
        }
        assertEquals(FAILED, delete ? cleanup.get(taskId).status() : service.get(taskId).status());
        assertEquals(FAILED,
                delete ? cleanup.latest(taskId).orElseThrow().status() : service.latest(taskId).orElseThrow().status());
        if (delete) {
            assertLedger(taskId, 1, 0, 0);
            assertEquals(-2L, commands.ttl("late"));
        } else
            assertTrue(commands.ttl("late") > 550);
        assertEquals(0, jdbc.queryForObject(
                "SELECT COUNT(*) FROM governance_writer WHERE cluster_id=1 AND database_no=?", Integer.class, db));
    }

    @ParameterizedTest
    @CsvSource({"true,false", "false,false", "true,true"})
    void pauseOrRevocationAfterScanBeforeReservationPreventsDispatch(boolean delete, boolean revoke) throws Exception {
        db = delete ? 13 : 14;
        commands.select(db);
        commands.set("stop", "fixture");
        var task = prepare(delete, "stop");
        var scanned = new CyclicBarrier(2);
        var release = new CyclicBarrier(2);
        doAnswer(call -> {
            var page = org.mockito.AdditionalAnswers.delegatesTo(adapter).answer(call);
            meet(scanned);
            meet(release);
            return page;
        }).when(writes).scan(eq(1L), eq(db), anyString(), anyString(), anyInt());
        long version = request(task.start());
        meet(scanned);
        try {
            assertEquals("ACTIVE", phase());
            long id = jdbc.queryForObject("SELECT task_id FROM governance_writer WHERE cluster_id=1 AND database_no=?",
                    Long.class, db);
            if (revoke) {
                // Simulate an out-of-band change without even bumping the task version.
                assertEquals(1, jdbc.update(
                        "UPDATE cleanup_governance_task SET cleanup_mode='STRICT',accepted_risk=NULL WHERE id=?", id));
                assertFalse(cleanup.get(id).allowsNameDeletion());
                assertLedger(id, 0, 0, 0);
            } else if (delete)
                request(() -> cleanup.pause(id, version, ACTOR));
            else
                request(() -> service.pause(id, version, ACTOR));
        } finally {
            meet(release);
            drain();
        }
        verify(writes, never()).unlinkIfPresentBatch(anyLong(), anyInt(), anyList());
        verify(writes, never()).applyTtlIfUnchangedBatch(anyLong(), anyInt(), anyList(), anyLong(), anyLong());
        assertEquals(-1L, commands.ttl("stop"));
        assertEquals(0, jdbc.queryForObject(
                "SELECT COUNT(*) FROM governance_writer WHERE cluster_id=1 AND database_no=?", Integer.class, db));
    }
}
