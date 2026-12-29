#!/usr/bin/env python3
"""Run selected M1 ITs in an isolated worker copy against owned Redis 7.4.2 processes only."""

import argparse
from collections import Counter
from contextlib import ExitStack
import os
from pathlib import Path
import random
import shutil
import socket
import subprocess
import tempfile
import time
from xml.etree import ElementTree


HOST = "127.0.0.1"
PACKAGE = "io.github.susongyan.redisops.worker.runtime."
WORKER = Path(__file__).resolve().parents[1] / "redis-ops-sync-worker"

# Surefire's no-match option must be disabled for sync-protocol. Check every selected
# method and parameterized invocation independently in the fresh sync-service reports.
SUITES = {
    "standalone": {
        "StandaloneSyncTaskRunnerIntegrationTest": {
            "copiesFullRdbAndContinuesWithNonIdempotentCommands": 3,
            "copiesADisklessFullSyncWithTheWritesBufferedDuringTheTransfer": 1,
            "spillsABurstIntoTheSpoolWhileTheApplierIsRateLimited": 1,
            "waitsOutASmallSpoolLimitAndReadsOnAsTheApplierFreesIt": 1,
            "aRecordThatDoesNotFitUnderTheSpoolLimitBlocksTheTaskOnce": 1,
            "recoversWhenNothingWasConsumedAfterTheFullSync": 1,
            "copiesTheWritesTheSourceTookWhileTheTaskWasDownAfterAFullSync": 1,
            "hybridWaitsForTheFinalRestoreAndRecoversALostFirstAckFromTheTarget": 1,
            "recoversAMissingInteriorSegmentFromTheConfirmedCursor": 2,
            "blocksAnUnconfirmedFullEvenAfterTheSourceBacklogExpires": 1,
            "blockedTakeoverNeitherReplaysNorDownloadsAFreshRdb": 1,
            "aPausedTaskDisconnectsAndClearsRpoBeforeTheSourceMoves": 3,
            "aResumeOfAnIdleTaskReportsCaughtUpAgain": 1,
        },
    },
    "cluster": {
        "ClusterSyncTaskRunnerIntegrationTest": {
            "copiesAllSourceMastersAndRecoversFromClusterCheckpoints": 3,
            "hybridBuffersDuringAnAnchorOutageWithoutAcknowledgingUnconfirmedCommands": 1,
            "aLiveSourceAddressChangeReconnectsOnlyTheAffectedChannel": 2,
            "coldTakeoverUsesTheOldAnchorAfterTheAddressChanges": 1,
            "incompleteFullSyncCannotReplayLocalRdbEvenWithSourceBacklog": 1,
            "aLateFullResyncRefusalKeepsEveryOtherSourceBehindTheResumeBarrier": 1,
            "aMissingCursorPreventsOtherChannelsFromApplying": 1,
            "convertsStandaloneToClusterAndSplitsSafeMultiKeyWrites": 1,
            "mergesClusterMasterChannelsIntoStandalone": 1,
            "recoversChannelsThatConsumedNothingAfterTheFullSync": 1,
            "recoversChannelsTheSourceWroteToWhileTheTaskWasDown": 1,
            "fenceRefusedWithClusterDownIsWaitedOutOnRecovery": 1,
            "fenceRefusedThroughTheBudgetBlocksAndKeepsTheChannelKeys": 1,
        },
        "ClusterSourceFailureIntegrationTest": {
            "reconnectAnsweredWithFullResyncBlocksTheTask": 1,
            "aPausedIncrementalRunnerDisconnectsAndUsesOnlyTheConfirmedCursor": 1,
            "aResumeWithOnlySkippedCommandsPendingReportsCaughtUpAgain": 1,
            "interruptedSourceConnectionResumesFromTheBacklog": 1,
        },
    },
    "sentinel": {
        "SyncSentinelFailoverIntegrationTest": {
            "hybridFollowsThePromotedReplicaOnlyWithContinuousHistory": 2,
        },
    },
}


def verify_reports(worker, suites):
    directory = worker / "sync-service/target/surefire-reports"
    for suite, methods in suites.items():
        name = PACKAGE + suite
        root = ElementTree.parse(directory / f"TEST-{name}.xml").getroot()
        cases = root.findall("testcase")
        expected = sum(methods.values())
        if (root.get("name") != name or root.get("tests") != str(expected)
                or any(root.get(field) != "0" for field in ("failures", "errors", "skipped"))
                or any(case.get("classname") != name or any(case.find(tag) is not None
                       for tag in ("failure", "error", "skipped")) for case in cases)):
            raise RuntimeError(f"Failed, skipped or missing {suite} cases")
        names = {case.get("name", "") for case in cases}
        if len(names) != len(cases) or Counter(n.split("(")[0] for n in names) != methods:
            raise RuntimeError(f"Unexpected or duplicate {suite} cases")
        print(f"{suite}: {expected} passed, zero skipped", flush=True)


def wait_for(predicate, description, seconds=15):
    deadline = time.monotonic() + seconds
    while not predicate():
        if time.monotonic() >= deadline:
            raise RuntimeError(description)
        time.sleep(0.1)


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=4)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def ports_for(scenario):
    # The existing standalone tests hard-code 6390 and 6391. Fail before starting
    # anything if either is occupied. Reserve cluster bus ports in the same check.
    if scenario == "sentinel":
        return []  # The Java fixture starts, checks and stops all four processes.
    for _ in range(50):
        start = random.randrange(16000, 40000)
        ports = [6390, 6391] if scenario == "standalone" else list(range(start, start + 8))
        bus = [p + 10000 for p in ports[:6]] if scenario == "cluster" else []
        try:
            with ExitStack() as stack:
                for port in ports + bus:
                    stack.enter_context(socket.socket()).bind((HOST, port))
                return ports
        except OSError:
            if scenario == "standalone":
                raise
    raise RuntimeError("No free loopback ports")


def start_redis(stack, root, scenario, env):
    ports = ports_for(scenario)
    cli = Path(env["REDIS_SERVER"]).with_name("redis-cli")

    def query(port, *args):
        return subprocess.run([cli, "-h", HOST, "-p", str(port), *args], env=env, cwd=root,
                              capture_output=True, text=True, timeout=4).stdout.splitlines()

    for i, port in enumerate(ports):
        directory = root / str(port)
        directory.mkdir()
        process = subprocess.Popen([
            env["REDIS_SERVER"], "--bind", HOST, "--port", str(port), "--save", "", "--appendonly", "no",
            "--repl-diskless-sync-delay", "0", "--repl-backlog-size", "32mb", "--cluster-node-timeout", "2000",
            "--cluster-enabled", "yes" if scenario == "cluster" and i < 6 else "no",
        ], cwd=directory, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        stack.callback(stop, process)

        def ready():
            if process.poll() is not None:
                raise RuntimeError("Redis failed to bind")
            return f"process_id:{process.pid}" in query(port, "INFO", "server")

        wait_for(ready, "Redis child PID not verified")

    if scenario == "standalone":
        env["REDIS_SYNC_IT"] = "true"
    elif scenario == "sentinel":
        env["REDIS_SYNC_SENTINEL_IT"] = "true"
    else:
        for group in (ports[:3], ports[3:6]):
            subprocess.run([cli, "--cluster", "create", *(f"{HOST}:{p}" for p in group),
                            "--cluster-replicas", "0", "--cluster-yes"], env=env, cwd=root,
                           stdout=subprocess.DEVNULL, timeout=45, check=True)
            wait_for(lambda: all("cluster_state:ok" in query(p, "CLUSTER", "INFO") for p in group),
                     "Cluster not ready")
        env.update(REDIS_SYNC_CLUSTER_IT="true",
                   SYNC_IT_CLUSTER_SOURCE_PORTS=",".join(map(str, ports[:3])),
                   SYNC_IT_CLUSTER_TARGET_PORTS=",".join(map(str, ports[3:6])),
                   SYNC_IT_CLUSTER_STANDALONE_SOURCE=str(ports[6]),
                   SYNC_IT_CLUSTER_STANDALONE_TARGET=str(ports[7]))


def run(scenario, offline):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("SYNC_", "REDIS"))}
    binary = shutil.which("redis-server")
    if not binary or "v=7.4.2" not in subprocess.check_output([binary, "--version"], text=True).split():
        raise RuntimeError("Redis 7.4.2 required")
    env.update(REDIS_SERVER=str(Path(binary).resolve()), SYNC_IT_POLICY_VERSION="v3")
    suites = SUITES[scenario]
    tests = ",".join(suite + "#" + "+".join(methods) for suite, methods in suites.items())
    with tempfile.TemporaryDirectory(prefix="sync-m1-") as tmp, ExitStack() as stack:
        root = Path(tmp)
        worker = root / "worker"
        shutil.copytree(WORKER, worker, ignore=shutil.ignore_patterns(".git", "target", "deploy"))
        start_redis(stack, root, scenario, env)
        print(f"Running {scenario} with isolated Redis 7.4.2 processes", flush=True)
        subprocess.run(["mvn", *(["-o"] if offline else []), "-B", "-ntp", "-pl", "sync-service", "-am",
                        "-Dtest=" + tests, "-Dsurefire.failIfNoSpecifiedTests=false", "test"],
                       cwd=worker, env=env, timeout=900, check=True)
        verify_reports(worker, suites)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=SUITES)
    parser.add_argument("--offline", action="store_true", help="Use the local Maven cache only")
    args = parser.parse_args()
    run(args.scenario, args.offline)
