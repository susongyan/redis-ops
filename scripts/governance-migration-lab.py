#!/usr/bin/env python3
"""Check historical impact backfill in an empty, loopback-only MySQL child."""
import contextlib
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from reliability import HOST, ROOT, start_mysql


def main():
    if os.geteuid() == 0 or not all(shutil.which(name) for name in ("mysql", "mysqld")):
        raise SystemExit("requires unprivileged user and local MySQL client/server")
    db = ROOT / "redis-ops-platform/bootstrap/src/main/resources/db/migration"
    seed = """
        INSERT INTO cleanup_governance_task(task_no,cluster_id,include_pattern,impact_limit,status,approval_status)
        VALUES ('created',1,'lab:*',5,'CREATED','PENDING'),
               ('started',1,'lab:*',6,'FAILED','APPROVED'),
               ('interrupted',1,'lab:*',7,'PAUSED','APPROVED'),
               ('deleted',1,'lab:*',8,'FAILED','APPROVED');
        INSERT INTO audit_log(operator_id,action,resource_type,resource_id,result)
        VALUES ('lab','CLEANUP_GOVERNANCE_START','CLEANUP_GOVERNANCE','2','SUCCESS');
        INSERT INTO cleanup_governance_run(task_id,run_no,status,deleted_keys)
        VALUES (3,'interrupted','RUNNING',0),(4,'deleted','FAILED',1);
    """
    query = "SELECT id,confirmed_count,unknown_count,unaffected_count,unsent_count FROM cleanup_governance_task ORDER BY id;"
    with tempfile.TemporaryDirectory(prefix="ops-migration-") as tmp, contextlib.ExitStack() as stack:
        env = {"PATH": os.environ["PATH"], "HOME": tmp}
        lab = start_mysql(stack, Path(tmp).resolve(), env)
        client = ["mysql", "--no-defaults", "--protocol=TCP", "-h", HOST, "-P", lab["LAB_SQL_PORT"],
                  "-u", lab["LAB_DB"], "-D", lab["LAB_DB"], "--batch", "--skip-column-names"]

        def sql(statement):
            return subprocess.run(client, input=statement, text=True, check=True, capture_output=True,
                                  env=dict(env, MYSQL_PWD=lab["LAB_DB_AUTH"]), timeout=20).stdout.strip()

        if sql("SELECT DATABASE()") != lab["LAB_DB"] or sql(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()") != "0":
            raise RuntimeError("unexpected database")
        for version in range(1, 55):
            file, = db.glob(f"V{version}__*.sql")
            sql(file.read_text())
        sql(seed)
        sql((db / "V55__governance_writer.sql").read_text())
        rows = [list(map(int, line.split())) for line in sql(query).splitlines()]
        if rows != [[1, 0, 0, 0, 0], [2, 0, 6, 0, 0], [3, 0, 7, 0, 0], [4, 0, 8, 0, 0]]:
            raise RuntimeError("invalid legacy budget")
        if sql("SELECT COUNT(*) FROM governance_writer") != "0":
            raise RuntimeError("legacy backfill must not manufacture writer ownership")
        # No executor is connected to this disposable instance. Simulate a V55 unresolved dispatch.
        sql("""
            INSERT INTO cleanup_governance_task(task_no,cluster_id,database_no,impact_limit,status,approval_status,unknown_count,version)
            VALUES ('live',1,1,10,'FAILED','APPROVED',1,7),('approved',1,2,10,'APPROVED','APPROVED',0,4);
            INSERT INTO governance_writer(cluster_id,database_no,kind,task_id,task_version,phase,reserved_count)
            VALUES (1,1,'CLEANUP',5,6,'UNCERTAIN',1);
        """)
        snapshot = "SELECT id,status,approval_status,version,confirmed_count,unknown_count,updated_at FROM cleanup_governance_task ORDER BY id"
        before = sql(snapshot)
        sql((db / "V56__cleanup_mode.sql").read_text())
        if sql(snapshot) != before or sql(
                "SELECT COUNT(*) FROM cleanup_governance_task WHERE cleanup_mode='STRICT' AND accepted_risk IS NULL") != "6":
            raise RuntimeError("migration changed historical evidence or granted authority")
        if sql("SELECT cluster_id,database_no,task_id,task_version,phase,reserved_count FROM governance_writer") != "1\t1\t5\t6\tUNCERTAIN\t1":
            raise RuntimeError("lost V55 writer")
        print("V56 strict without grant=6, preserved V55 UNCERTAIN=1, historical writers=0")
        print("V55 historical unknown counts:", [row[2] for row in rows])


if __name__ == "__main__":
    main()
