"""V56 release checks on a new local Docker MySQL. Never accepts a DB URL."""
import os
import shutil
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / 'redis-ops-platform/sql'
BASE = 'da4d69de02a1cbd097cab727b13a0bfabfc08575'
DB = 'redis_governance'


def run(*args, data=None, env=None):
    p = subprocess.run(args, input=data, stdout=subprocess.PIPE, text=True, check=True, env=env)
    return p.stdout.strip()


def main():
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        for label, folder in [('platform','redis-ops-platform/bootstrap'), ('worker','redis-ops-sync-worker/sync-service')]:
            jar, = (ROOT / folder / 'target').glob('*.jar')
            run('unzip','-q',jar,'BOOT-INF/lib/*','BOOT-INF/classes/*','-d',label)
        cp = '.:platform/BOOT-INF/classes:platform/BOOT-INF/lib/*:worker/BOOT-INF/classes:worker/BOOT-INF/lib/*'
        run('javac','-cp',cp,'-d','.',ROOT / 'scripts/fixtures/M1ReleaseDatabase.java')
        root, worker = secrets.token_hex(24), secrets.token_hex(24)
        container = run('docker','run','-d','-e','MYSQL_ROOT_HOST=%','-e','MYSQL_ROOT_PASSWORD',
                        '-p','127.0.0.1::3306','mysql:8.4',env=dict(os.environ,MYSQL_ROOT_PASSWORD=root))
        try:
            port = run('docker','port',container,'3306').removeprefix('127.0.0.1:')
            env = dict(os.environ,LAB_ROOT=root,LAB_WORKER=worker,LAB_PORT=str(int(port)))

            def sql(query):
                return run('docker','exec','-i','-e','MYSQL_PWD',container,'mysql','--protocol=tcp',
                           '-h127.0.0.1','-uroot','-BN',data=query,env=dict(os.environ,MYSQL_PWD=root))
            for _ in range(100):
                if subprocess.run(
                        ['docker','exec',container,'mysqladmin','--protocol=tcp','ping','--silent'],
                        stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode == 0:
                    break
                time.sleep(1)
            shutil.copyfile(SQL/"10-worker-grants.sql.template", "worker.sql")
            for arm in ['fresh','history','legacy']:
                if arm=='fresh':
                    sql((SQL / 'latest/redis-governance-init.sql').read_text())
                elif arm=='legacy':
                    sql(run('git','-C',ROOT,'show',BASE+':redis-ops-platform/sql/latest/redis-governance-init.sql'))
                else:
                    sql('CREATE DATABASE redis_governance CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci')
                subprocess.run(['java','-cp',cp,'M1ReleaseDatabase',arm],env=env,check=True)
                sql('DROP DATABASE redis_governance')
        finally:
            run('docker','rm','-f','-v',container)


if __name__ == '__main__':
    main()
