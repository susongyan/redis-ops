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
        for file in ("V1__asset_management.sql", "V22__cleanup_governance.sql"):
            sql((db / file).read_text())
        sql(seed)
        sql((db / "V55__governance_writer.sql").read_text())
        rows = [list(map(int, line.split())) for line in sql(query).splitlines()]
        if rows != [[1, 0, 0, 0, 0], [2, 0, 6, 0, 0], [3, 0, 7, 0, 0], [4, 0, 8, 0, 0]]:
            raise RuntimeError("invalid legacy budget")
        print("V55 historical unknown counts:", [row[2] for row in rows])


if __name__ == "__main__":
    main()
