#!/usr/bin/env python3
"""Validate the M1 standalone matrix in a fresh Surefire report and export aggregates only."""
import argparse
import csv
import json
import math
from pathlib import Path
import re
from statistics import median
from xml.etree import ElementTree

CASES = {"normal": 500, "slow": 200, "overload": 500}
SUITE = "io.github.susongyan.redisops.worker.runtime.SyncHybridBenchmarkTest"
FIELDS = """requested_ops seed_keys ack_ms first_in_ms checkpoint_ms full_writes total_writes actual_ops
gap_start gap_end gap_per_s drain_ms confirmed_ops peak_spool peak_omem cpu_ms gc_ms heap threads
connections cut gap_drained resyncs io_read io_written rdb_written queue_written verified""".split()


def require(valid, message):
    if not valid:
        raise SystemExit("H6 validation failed: " + message)


def extract(xml, version):
    suite = ElementTree.parse(xml).getroot()
    cases = suite.findall("testcase")
    require(suite.get("name") == SUITE and suite.get("tests") == "1"
            and len(cases) == 1 and cases[0].get("classname") == SUITE
            and cases[0].get("name", "").split("(")[0] == "fullImportUnderWrites"
            and all(suite.get(k) == "0" for k in ("errors", "failures", "skipped"))
            and not any(cases[0].find(k) is not None for k in ("error", "failure", "skipped")),
            "expected one passing fullImportUnderWrites test")
    output = cases[0].findtext("system-out", "")
    sources = re.findall(r"^SYNC_M1_SOURCE ops=(\d+) redis=([\d.]+)$", output, re.M)
    require(len(sources) == 1 and sources[0][1] == "7.4.2" and int(sources[0][0]) > max(CASES.values()),
            "missing Redis 7.4.2 calibration above the target")
    variants = [("SPOOL", "NONE"), ("MEMORY", "NONE"), ("SPOOL", "AES_GCM")]
    if version == "candidate":
        variants.extend([("HYBRID", "NONE"), ("HYBRID", "AES_GCM")])
    expected = {(i, case, mode, cipher) for i in (1, 2, 3) for case in CASES for mode, cipher in variants}
    rows = []
    for raw in re.findall(r"^SYNC_M1_H6 (.+)$", output, re.M):
        row = json.loads(raw)
        key = tuple(row[k] for k in ("round", "profile", "mode", "encryption"))
        require(type(row["round"]) is int and key in expected, "unexpected or duplicate measurement")
        expected.remove(key)
        require(all(type(row.get(k)) in (int, float) and math.isfinite(row[k])
                    and (k == "gap_per_s" or row[k] >= 0) for k in FIELDS),
                "missing or invalid measurement")
        require(row["seed_keys"] == 1024 and row["verified"] == 1088 and row["total_writes"] > row["full_writes"] > 0
                and row["cut"] > 0 and row["gap_drained"] == row["resyncs"] == 0,
                "incomplete import, unexpected reconnect or unconfirmed drain")
        require(row["requested_ops"] == CASES[row["profile"]] and 0 < row["actual_ops"] <= row["requested_ops"],
                "unexpected load")
        require((row["rdb_written"] > 0) == (row["mode"] == "SPOOL")
                and (row["queue_written"] > 0) == (row["mode"] != "MEMORY")
                and row["io_written"] >= row["rdb_written"] + row["queue_written"], "wrong I/O path")
        rows.append(row)
    require(not expected, "missing rounds, modes, encryption variants or load profiles")
    return sources[0], rows


def report(xml, version, target):
    (producer, redis), rows = extract(xml, version)
    with target.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, ["round", "profile", "mode", "encryption", *FIELDS],
                                extrasaction="ignore", lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print(f"### {version} · Redis {redis} · {len(rows)} trials · source only {producer} OPS")
    print("\nMedians of three trials. Input below 98% in any trial disqualifies a throughput claim.")
    print("A rising gap means this load did not hold steady. All final checkpoints and 1,088 keys verified.\n")
    print("|Profile|Mode|File protection|Actual OPS|Full ms|ACK ms|First input ms|Gap MiB/s|Drain ms|RDB MiB|Input|")
    print("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|")
    for case in CASES:
        for mode, enc in sorted({(row["mode"], row["encryption"]) for row in rows}):
            group = [r for r in rows if (r["profile"], r["mode"], r["encryption"]) == (case, mode, enc)]
            sufficient = all(r["actual_ops"] >= CASES[case] * 0.98 for r in group)

            def mid(k):
                return median(r[k] for r in group)

            print(f"|{case}|{mode}|{enc}|{mid('actual_ops')}|{mid('checkpoint_ms')}|{mid('ack_ms')}|"
                  f"{mid('first_in_ms')}|{mid('gap_per_s') / 2**20:.2f}|{mid('drain_ms')}|"
                  f"{mid('rdb_written') / 2**20:.2f}|{'OK' if sufficient else 'INSUFFICIENT_INPUT'}|")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("xml", type=Path)
    parser.add_argument("version", choices=("baseline", "candidate"))
    parser.add_argument("csv", type=Path)
    args = parser.parse_args()
    report(args.xml, args.version, args.csv)
