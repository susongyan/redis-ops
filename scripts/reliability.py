#!/usr/bin/env python3
"""Run only the TTL lab tests on private, disposable native processes. No endpoint arguments."""
import argparse
import contextlib
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import socket
import sys
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
HOST = "127.0.0.1"


def port():
    with socket.socket() as s:
        s.bind((HOST, 0))
        return s.getsockname()[1]


@contextlib.contextmanager
def child(command, directory, env):
    with (directory / "process.log").open("wb") as log:
        proc = subprocess.Popen(command, cwd=directory, stdout=log, stderr=log, env=env)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def ready(proc, check):
    for _ in range(240):
        if proc.poll() is not None:
            raise RuntimeError("lab process exited during startup")
        if check():
            return
        time.sleep(.25)
    raise TimeoutError("lab startup deadline exceeded")


def start_mysql(stack, root, env):
    directory = root / "mysql"
    directory.mkdir()
    sql_port = port()
    name = "lab" + secrets.token_hex(10)
    password = secrets.token_hex(24)
    init = directory / "init.sql"
    init.write_text(
        "ALTER USER 'root'@'localhost' ACCOUNT LOCK;\n"
        f"CREATE DATABASE {name};\n"
        f"CREATE USER '{name}'@'127.0.0.1' IDENTIFIED BY '{password}';\n"
        f"GRANT ALL ON {name}.* TO '{name}'@'127.0.0.1';\n")
    base = [shutil.which("mysqld"), "--no-defaults", "--datadir=" + str(directory / "data"),
            "--secure-file-priv=NULL", "--skip-log-bin", "--innodb-buffer-pool-size=64M"]
    with (directory / "init.log").open("wb") as log:
        subprocess.run(base + ["--initialize-insecure"], check=True, cwd=directory, env=env,
                       stdout=log, stderr=log, timeout=120)
    command = base + ["--mysqlx=OFF", "--skip-name-resolve", "--bind-address=" + HOST,
                      "--port=" + str(sql_port), "--socket=" + str(directory / "db.sock"),
                      "--pid-file=" + str(directory / "db.pid"), "--init-file=" + str(init)]
    server = stack.enter_context(child(command, directory, env))
    ready(server, lambda: "ready for connections" in (directory / "process.log").read_text(errors="replace"))
    init.unlink()
    return {"LAB_SQL_PORT": str(sql_port), "LAB_DB": name, "LAB_DB_AUTH": password}


def clusters(stack, root, env, auth):
    """Two fresh clusters. Only the first has replicas. Never take an endpoint from the caller."""
    def cli(p, *args):
        result = subprocess.run(["redis-cli", "--raw", "-h", HOST, "-p", str(p), *args],
                                capture_output=True, text=True, env=dict(env, REDISCLI_AUTH=auth), timeout=5)
        if result.returncode:
            return ""
        return result.stdout.strip()

    def group(label, replicas):
        nodes = {}
        for index in range(3 * (1 + replicas)):
            # Redis 6 uses a fixed bus offset. Check both ports before launching the child.
            for _ in range(100):
                p = 20000 + secrets.randbelow(20000)
                try:
                    with socket.socket() as main, socket.socket() as bus:
                        main.bind((HOST, p))
                        bus.bind((HOST, p + 10000))
                    break
                except OSError:
                    continue
            else:
                raise RuntimeError("no free lab cluster ports")
            directory = root / (label + str(index))
            directory.mkdir()
            conf = directory / "redis.conf"
            conf.write_text(f"bind {HOST}\nport {p}\nrequirepass {auth}\nmasterauth {auth}\n"
                            "cluster-enabled yes\ncluster-config-file nodes.conf\ncluster-node-timeout 3000\n"
                            "cluster-announce-ip 127.0.0.1\nrepl-diskless-sync-delay 0\n"
                            'save ""\nappendonly no\nmaxmemory 64mb\nmaxmemory-policy noeviction\n')
            proc = stack.enter_context(child(["redis-server", str(conf)], directory, env))
            ready(proc, lambda: f"process_id:{proc.pid}" in cli(p, "INFO", "server").splitlines())
            nodes[p] = proc
        cmd = ["redis-cli", "--cluster", "create", *(f"{HOST}:{p}" for p in nodes),
               "--cluster-replicas", str(replicas), "--cluster-yes"]
        subprocess.run(cmd, check=True, env=dict(env, REDISCLI_AUTH=auth),
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=60)
        for p, proc in nodes.items():
            ready(proc, lambda: "cluster_state:ok" in cli(p, "CLUSTER", "INFO").splitlines())
        return nodes

    a = group("a", 1)
    b = group("b", 0)
    replica = next(p for p in a if cli(p, "ROLE").startswith("slave"))
    ready(a[replica], lambda: "master_link_status:up" in cli(replica, "INFO", "replication"))
    old = int(cli(replica, "ROLE").splitlines()[2])
    if old not in a or cli(replica, "CLUSTER", "FAILOVER") != "OK":
        raise RuntimeError("lab promotion rejected")
    ready(a[replica], lambda: cli(replica, "ROLE").startswith("master"))
    ready(a[old], lambda: cli(old, "ROLE").startswith("slave"))
    a[old].terminate()
    a[old].wait(timeout=10)
    ready(a[replica], lambda: "cluster_state:ok" in cli(replica, "CLUSTER", "INFO"))
    print("lab cluster promotion and old-node stop verified", flush=True)
    # A different shard is promoted by the test between SCAN and apply.
    standby = next(p for p in a if p != old and cli(p, "ROLE").startswith("slave"))
    ready(a[standby], lambda: "master_link_status:up" in cli(standby, "INFO", "replication"))
    primary = int(cli(standby, "ROLE").splitlines()[2])
    if primary not in a or primary in (replica, old):
        raise RuntimeError("unexpected lab replication pair")
    return {"LAB_PRIMARY": str(primary), "LAB_PRIMARY_PID": str(a[primary].pid),
            "LAB_STANDBY": str(standby), "LAB_STANDBY_PID": str(a[standby].pid),
            "LAB_A": str(replica), "LAB_B": str(next(iter(b))),
            "LAB_A_PID": str(a[replica].pid), "LAB_B_PID": str(next(iter(b.values())).pid)}


def run(redis_only, with_clusters):
    for tool in ["redis-server", "redis-cli", "mvn"] + ([] if redis_only else ["mysqld"]):
        if not shutil.which(tool):
            raise SystemExit("missing local test binary: " + tool)
    if os.geteuid() == 0:
        raise SystemExit("run as an unprivileged user")
    with tempfile.TemporaryDirectory(prefix="ops-lab-") as tmp, contextlib.ExitStack() as stack:
        root = Path(tmp).resolve()
        env = {k: os.environ[k] for k in ("PATH", "JAVA_HOME", "HOME", "LANG") if k in os.environ}
        auth = secrets.token_hex(24)
        redis_port = port()
        conf = root / "redis.conf"
        conf.write_text(f"bind {HOST}\nport {redis_port}\nprotected-mode yes\nrequirepass {auth}\n"
                        f"user noeval on >{auth} ~* +@all -eval -evalsha\n"
                        'save ""\nappendonly no\nmaxmemory 96mb\nmaxmemory-policy noeviction\n')
        server = stack.enter_context(child(["redis-server", str(conf)], root, env))

        def stats():
            result = subprocess.run(["redis-cli", "-h", HOST, "-p", str(redis_port), "--raw", "INFO"],
                                    env=dict(env, REDISCLI_AUTH=auth), capture_output=True, text=True, timeout=4)
            return dict(line.split(":", 1) for line in result.stdout.splitlines() if ":" in line)

        ready(server, lambda: stats().get("process_id") == str(server.pid))
        lab = dict(env, LAB_REDIS_PORT=str(redis_port), LAB_REDIS_AUTH=auth, LAB_REDIS_PID=str(server.pid))
        suites = ["TtlRedisLabTest"]
        if not redis_only:
            lab.update(start_mysql(stack, root, env))
            suites.append("TtlGovernanceLabTest")
        if with_clusters:
            lab.update(clusters(stack, root, env, auth))
            suites.append("TtlClusterLabTest")
        platform = ROOT / "redis-ops-platform"
        reports = platform / "bootstrap/target/surefire-reports"
        tests = {s: reports / ("TEST-io.github.susongyan.redisops.platform.bootstrap." + s + ".xml")
                 for s in suites}
        for report in tests.values():
            report.unlink(missing_ok=True)
        command = ["mvn", "-o", "-B", "-ntp", "-s", ".mvn/settings.xml", "-pl", "bootstrap", "-am",
                   "-Dtest=" + ",".join(suites), "-Dsurefire.failIfNoSpecifiedTests=false", "test"]
        # No application boot, external profiles, inherited service URLs or ambient Maven options.
        with subprocess.Popen(command, cwd=platform, env=lab, start_new_session=True) as build:
            deadline = time.monotonic() + 300
            try:
                while build.poll() is None:
                    if time.monotonic() > deadline or server.poll() is not None:
                        raise RuntimeError("lab deadline or Redis process lost")
                    time.sleep(.5)
            finally:
                if build.poll() is None:
                    os.killpg(build.pid, signal.SIGTERM)
                    try:
                        build.wait(10)
                    except subprocess.TimeoutExpired:
                        os.killpg(build.pid, signal.SIGKILL)
                        build.wait()
        results = stats()
        for key in ("redis_version", "used_memory_peak", "total_commands_processed", "evicted_keys",
                    "rejected_connections", "used_cpu_sys", "used_cpu_user"):
            value = results[key]
            if not re.fullmatch(r"[0-9.]+", value):
                raise RuntimeError("invalid lab metrics")
            print(f"lab {key}={value}", flush=True)
        if build.returncode:
            raise SystemExit(build.returncode)
        if results["evicted_keys"] != "0" or results["rejected_connections"] != "0":
            raise RuntimeError("resource boundary reached")
        for suite, report in tests.items():
            counts = ET.parse(report).getroot().attrib
            if int(counts["tests"]) < 1 or any(int(counts[k]) for k in ("skipped", "failures", "errors")):
                raise RuntimeError("incomplete lab coverage: " + suite)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--redis-only", action="store_true", help="only run the Redis adapter suite")
    parser.add_argument("--clusters", action="store_true", help="add a 3+3 and a 3-master cluster, promote and stop one node")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    run(args.redis_only, args.clusters)
