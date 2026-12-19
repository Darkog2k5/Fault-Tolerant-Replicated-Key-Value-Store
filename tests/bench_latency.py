"""Đo độ trễ ghi/đọc theo chế độ nhất quán trên cụm tiến trình thật.

Chạy: python tests/bench_latency.py [--samples 200]
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "client_proxy"))

from bench_recovery import percentile95
from cluster_harness import Cluster
from smart_client import SmartKVClient

MODES = ("SYNC", "QUORUM", "ASYNC")
BACKUPS = ("backup-1", "backup-2")
BLOCK = 20


def timed(action) -> tuple[float, object]:
    started = time.perf_counter()
    result = action()
    return (time.perf_counter() - started) * 1000, result


def summary(samples: list[float]) -> dict[str, float]:
    return {
        "n": len(samples),
        "min": round(min(samples), 3),
        "tb": round(statistics.mean(samples), 3),
        "trung_vi": round(statistics.median(samples), 3),
        "p95": round(percentile95(samples), 3),
        "max": round(max(samples), 3),
    }


def measure_writes(cluster: Cluster, samples: int, modes=MODES) -> dict[str, dict]:
    """Đo theo khối xen kẽ để máy chậm dần không thiên vị chế độ nào; nghỉ để hàng đợi ASYNC rút hết."""
    results: dict[str, list[float]] = {mode: [] for mode in modes}
    for block in range(-(-samples // BLOCK)):
        for shift in range(len(modes)):
            mode = modes[(block + shift) % len(modes)]
            for index in range(min(BLOCK, samples - len(results[mode]))):
                elapsed, response = timed(lambda: cluster.write(f"w{index}", "x" * 64, consistency=mode))
                assert response.status_code == 200, response.text
                results[mode].append(elapsed)
            time.sleep(0.5)
    return {mode: summary(values) for mode, values in results.items()}


def measure(cluster: Cluster, samples: int) -> dict[str, object]:
    cluster.write("warm-up", "x")
    report: dict[str, object] = {"ghi, 3 node khoẻ (ms)": measure_writes(cluster, samples)}

    stale = 0
    for index in range(samples // 2):
        version = cluster.write("stale", index).json()["version"]
        stale += sum(cluster.read(node, "stale").json()["version"] < version for node in BACKUPS)
    report["đọc thẳng Backup ngay sau SYNC"] = {"đọc": samples // 2 * len(BACKUPS), "bản cũ": stale}

    with SmartKVClient(cluster.url("primary"), [cluster.url(node) for node in BACKUPS], cache_ttl=3600) as kv:
        stale = 0
        for index in range(samples):
            version = kv.put("stale", index)["version"]
            stale += kv.get("stale", bypass_cache=True)["version"] < version
        report["đọc SmartKVClient ngay sau SYNC"] = {"đọc": samples, "bản cũ": stale}
        time.sleep(0.5)
        report["đọc (ms)"] = {
            "mạng": summary([timed(lambda: kv.get("stale", bypass_cache=True))[0] for _ in range(samples)]),
            "cache": summary([timed(lambda: kv.get("stale"))[0] for _ in range(samples)]),
        }

    cluster.set_backup_faults(1, replicate_delay_ms=1000)
    report["ghi, backup-1 chậm 1 giây (ms)"] = measure_writes(cluster, BLOCK, ("SYNC", "QUORUM"))
    cluster.set_backup_faults(1, replicate_delay_ms=0)
    time.sleep(2)

    cluster.stop_backup(1)
    codes = [cluster.write("dead", "x", consistency="SYNC").status_code for _ in range(5)]
    report["ghi, backup-1 chết (ms)"] = {"SYNC": f"HTTP {sorted(set(codes))}", **measure_writes(cluster, BLOCK, ("QUORUM", "ASYNC"))}
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=200)
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")
    with tempfile.TemporaryDirectory(prefix="kv-latency-", ignore_cleanup_errors=True) as temp_dir:
        cluster = Cluster(temp_dir)
        try:
            cluster.start_primary()
            cluster.wait_health("primary", status="ALIVE")
            for node in BACKUPS:
                cluster.start_backup(node)
            for node in BACKUPS:
                cluster.wait_health(node, status="ALIVE")
            print(json.dumps(measure(cluster, args.samples), ensure_ascii=False, indent=2))
        finally:
            cluster.close()


if __name__ == "__main__":
    main()
