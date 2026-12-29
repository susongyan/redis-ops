import java.sql.*;
import java.time.Instant;
import java.util.List;
import org.flywaydb.core.Flyway;
import org.apache.ibatis.session.*;
import io.github.susongyan.redisops.platform.infrastructure.persistence.SyncDispatchMapper;
import io.github.susongyan.redisops.worker.persistence.WorkerSyncMapper;
import io.github.susongyan.redisops.worker.domain.WorkerSyncChannelCheckpoint;

/** Only used by the temporary MySQL child in m1-release-lab.py. */
public class M1ReleaseDatabase {
    static final String URL = "jdbc:mysql://127.0.0.1:" + Integer.parseInt(System.getenv("LAB_PORT"))
            + "/redis_governance?allowPublicKeyRetrieval=true&useSSL=false";
    static final String password = System.getenv("LAB_ROOT");
    static void check(boolean ok, String detail) {
        if (!ok) throw new AssertionError(detail);
    }
    static void migrate(int version, int count) {
        var flyway = Flyway.configure().dataSource(URL, "root", password)
                .locations("filesystem:platform/BOOT-INF/classes/db/migration").target(String.valueOf(version)).load();
        check(flyway.migrate().migrationsExecuted == count, "migration count");
        check(flyway.info().current().getVersion().getVersion().equals(String.valueOf(version)), "version");
        if (version == 56) {
            flyway.validate();
            check(flyway.migrate().migrationsExecuted == 0, "repeat migration");
        }
        System.out.println("LAB target=" + version + " executed=" + count);
    }
    static String scalar(Statement s, String query) throws SQLException {
        try (var result = s.executeQuery(query)) {
            check(result.next(), query);
            return result.getString(1);
        }
    }
    static SqlSession session(Connection c, Class<?> mapper) {
        var cfg = new Configuration();
        cfg.setMapUnderscoreToCamelCase(true);
        cfg.addMapper(mapper);
        return new SqlSessionFactoryBuilder().build(cfg).openSession(c);
    }
    public static void main(String[] args) throws Exception {
        String arm = args[0];
        try (var c = DriverManager.getConnection(URL, "root", password); var s = c.createStatement()) {
            if (arm.equals("fresh")) migrate(56, 0);
            if (arm.equals("history")) {
                migrate(55, 55);
                s.executeUpdate("INSERT INTO cleanup_governance_task(task_no,cluster_id,database_no,impact_limit,status,approval_status,unknown_count,version) VALUES ('live',1,1,10,'FAILED','APPROVED',1,7),('approved',1,2,10,'APPROVED','APPROVED',0,4)");
                s.executeUpdate("INSERT INTO governance_writer(cluster_id,database_no,kind,task_id,task_version,phase,reserved_count) VALUES (1,1,'CLEANUP',1,6,'UNCERTAIN',1)");
                migrate(56, 1);
                check("2".equals(scalar(s,"SELECT COUNT(*) FROM cleanup_governance_task WHERE cleanup_mode='STRICT' AND accepted_risk IS NULL AND approval_status='APPROVED'")), "legacy grants");
                check("1".equals(scalar(s,"SELECT COUNT(*) FROM governance_writer w JOIN cleanup_governance_task t ON w.task_id=t.id WHERE w.phase='UNCERTAIN' AND w.reserved_count=1 AND t.unknown_count=1 AND t.version=7")), "lost ledger");
                System.out.println("LAB historical STRICT=2 UNCERTAIN=1");
            }
            if (arm.equals("legacy")) migrate(51, 14);
            s.executeUpdate("INSERT INTO redis_cluster(id,name,environment,owner,mode,endpoint) VALUES(1,'source','TEST','fixture','STANDALONE','127.0.0.1:1'),(2,'target','TEST','fixture','STANDALONE','127.0.0.1:2')");
            for (int i=1;i<=2;i++) {
                s.executeUpdate("INSERT INTO sync_task(id,task_no,source_cluster_id,target_cluster_id,purpose,sync_mode,status,include_patterns_json,exclude_patterns_json,command_policy_json,desired_action,reset_mode,full_sync_epoch,assigned_worker) VALUES ("+i+",'LAB-"+i+"',1,2,'ADHOC','FULL_AND_INCREMENTAL','STARTING','[]','[]','{}','START','"+(i==1?"FLUSH":"PRESERVE")+"','lab-epoch','lab')");
            }
            s.executeUpdate("INSERT INTO sync_runtime(task_id,runtime_id,phase) SELECT id,UUID(),'IDLE' FROM sync_task");
            if (arm.equals("legacy")) {
                migrate(56, 5);
                check("1".equals(scalar(s,"SELECT COUNT(*) FROM sync_runtime WHERE task_id=1 AND flush_started_epoch='lab-epoch'")), "missing marker");
                check("1".equals(scalar(s,"SELECT COUNT(*) FROM sync_runtime WHERE task_id=2 AND flush_started_epoch IS NULL")), "marker control");
                System.out.println("LAB V52 marker=1 preserve=0");
            }
            if (arm.equals("history")) return;
            String host = scalar(s,"SELECT SUBSTRING_INDEX(USER(),'@',-1)");
            check(host.matches("[a-zA-Z0-9.:-]+"),"unexpected MySQL peer");
            String account = "'redis_ops_worker'@'" + host + "'";
            s.executeUpdate("CREATE USER IF NOT EXISTS "+account+" IDENTIFIED BY '"+System.getenv("LAB_WORKER")+"'");
            for (String line : java.nio.file.Files.readAllLines(java.nio.file.Path.of("worker.sql"))) {
                if (line.startsWith("GRANT ")) s.executeUpdate(line.replace("REPLACE_WORKER_HOST",host));
            }
            s.executeUpdate("INSERT INTO sync_worker_registry(instance_name,heartbeat_at,dispatch_reported_at,runtime_owner,max_tasks,max_prechecks) VALUES ('lab',NOW(3),NOW(3),'lab-owner',2,1)");
            s.executeUpdate("INSERT INTO async_job(job_type,biz_id,payload_json,status,idempotency_key,next_run_at) VALUES ('SYNC_START',2,'{}','PENDING','test',NOW(3))");
            s.executeUpdate("INSERT INTO sync_precheck_report(task_id,status,report_json,checked_at,valid_until) VALUES(1,'PASSED','{}',NOW(3),DATE_ADD(NOW(3),INTERVAL 10 MINUTE))");
            s.executeUpdate("INSERT INTO sync_full_progress(task_id,full_sync_epoch,channel_id,stage,status) VALUES (1,'lab-epoch','a','RDB','RUNNING'),(1,'lab-epoch','b','RDB','RUNNING'),(1,'other','a','RDB','RUNNING')");
            try (var wc=DriverManager.getConnection(URL,"redis_ops_worker",System.getenv("LAB_WORKER"));
                 var ws=session(wc,WorkerSyncMapper.class)) {
                var m=ws.getMapper(WorkerSyncMapper.class);
                check(m.latestPrecheckExpired(1)==0,"precheck");
                m.deleteFullProgress(1,"lab-epoch","a");
                m.insertEvent(1,"READY","STARTING","lab","test");
                m.upsertChannel(new WorkerSyncChannelCheckpoint(1,"a","lab","[]","test",11,10,"ACTIVE",null,Instant.now()));
                check(m.sourceChannels(1).size()==1,"channel");
                ws.commit();
                for(String col : List.of("report_json FROM sync_precheck_report","message FROM sync_task_event")) {
                    try (var q=wc.createStatement()) {
                        q.executeQuery("SELECT "+col);
                        throw new AssertionError("read exceeded grant");
                    } catch(SQLException error) {check(error.getErrorCode()==1143, "expected column denial "+error.getErrorCode());}
                }
            }
            check("2".equals(scalar(s,"SELECT COUNT(*) FROM sync_full_progress WHERE channel_id='b' OR full_sync_epoch='other'")), "delete escaped");
            check("2".equals(scalar(s,"SELECT COUNT(*) FROM sync_full_progress")), "delete failed");
            System.out.println("LAB grants OK collation="+scalar(s,"SELECT CONCAT(COLLATION(w.instance_name),'/',COLLATION(t.assigned_worker)) FROM sync_worker_registry w CROSS JOIN sync_task t LIMIT 1"));
            try(var ps=session(c,SyncDispatchMapper.class)) {
                var m=ps.getMapper(SyncDispatchMapper.class);
                var req=m.pending(60).getFirst();
                check("lab".equals(req.manual()) && m.assign(req,m.workers(60).getFirst(),30,60)==1,"manual routing");
                ps.commit();
                System.out.println("LAB manual assigned=1 arm="+arm);
            }
        }
    }
}
