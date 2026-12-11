"""Đo Read-Your-Writes / Monotonic Reads khi cụm thật bị phá ngẫu nhiên.

Chạy: python tests/stress_consistency.py [--seconds 60] [--sessions 6]

Mỗi lần đọc qua SmartKVClient được đối chứng bằng một lần đọc thẳng Backup ngẫu nhiên. Đọc lùi =
version của khóa thấp hơn version mà chính phiên đó đã ghi hoặc đã đọc trước đó.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import tempfile
import time
import uuid
from collections import Counter
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "client_proxy"))

from cluster_harness import Cluster
from smart_client import AsyncSmartKVClient, SmartClientError

BACKUPS = ("backup-1", "backup-2")


async def run_session(cluster: Cluster, seed: int, end: float, count: Counter, reads: list) -> None:
    rnd = random.Random(seed)
    seen: dict[str, int] = {}
    client = AsyncSmartKVClient(
        cluster.url("primary"), [cluster.url(b) for b in BACKUPS], session_id=f"s{seed}"
    )
    async with client as kv, httpx.AsyncClient(trust_env=False, timeout=2.0) as raw:
        while time.monotonic() < end:
            key = f"k{rnd.randrange(5)}"
            try:
                if rnd.random() < 0.35:
                    mode = rnd.choice(("ASYNC", "QUORUM", "SYNC"))
                    if rnd.random() < 0.15:
                        result = await kv.delete(key, consistency=mode)
                    else:
                        result = await kv.put(key, uuid.uuid4().hex, consistency=mode)
                    count["ghi"] += 1
                else:
                    result, _ = await kv.get_with_meta(key, bypass_cache=rnd.random() < 0.6)
                    count["đọc SmartKVClient"] += 1
                    count["đọc lùi SmartKVClient"] += result["version"] < seen.get(key, 0)
                    reads.append((key, result["version"], result.get("value")))
                    url = cluster.url(rnd.choice(BACKUPS))
                    direct = await raw.get(f"{url}/api/v1/read/{key}")
                    if direct.status_code == 200:
                        count["đọc thẳng Backup"] += 1
                        count["đọc lùi Backup"] += direct.json()["version"] < seen.get(key, 0)
                seen[key] = max(seen.get(key, 0), result["version"])
            except (SmartClientError, httpx.HTTPError):
                count["thao tác bị từ chối/timeout"] += 1
            await asyncio.sleep(rnd.uniform(0, 0.03))


async def run_chaos(cluster: Cluster, end: float, count: Counter) -> None:
    rnd = random.Random(99)

    def break_and_repair(node: str, kind: str) -> None:
        if kind == "kill":
            cluster.stop_backup(node)
            time.sleep(2)
            cluster.start_backup(node)
            cluster.wait_health(node)
        elif kind == "treo":
            cluster.suspend_backup(node)
            time.sleep(2.5)
            cluster.resume_backup(node)
        else:
            fault = {"replicate_delay_ms": 800} if kind == "chậm" else {"fail_replicate": True}
            cluster.set_backup_faults(node, **fault)
            time.sleep(3)
            cluster.set_backup_faults(node, replicate_delay_ms=0, fail_replicate=False)

    while time.monotonic() < end - 6:
        kind = rnd.choice(("kill", "treo", "chậm", "từ chối"))
        await asyncio.to_thread(break_and_repair, rnd.choice(BACKUPS), kind)
        count[f"sự cố: {kind}"] += 1
        await asyncio.sleep(1)


async def run(cluster: Cluster, seconds: float, sessions: int) -> tuple[Counter, list]:
    count: Counter = Counter()
    reads: list = []
    end = time.monotonic() + seconds
    await asyncio.gather(
        *(run_session(cluster, seed, end, count, reads) for seed in range(sessions)),
        run_chaos(cluster, end, count),
    )
    return count, reads


def wal(cluster: Cluster, node: str) -> list[dict]:
    return [json.loads(line) for line in cluster.wal_path(node).read_text(encoding="utf-8").splitlines()]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=60)
    parser.add_argument("--sessions", type=int, default=6)
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")

    # Windows có thể giữ file log thêm một lúc sau khi tiến trình bị giết.
    with tempfile.TemporaryDirectory(prefix="kv-stress-", ignore_cleanup_errors=True) as temp_dir:
        cluster = Cluster(temp_dir)
        try:
            cluster.start_primary()
            cluster.wait_health("primary", status="ALIVE")
            for node in BACKUPS:
                cluster.start_backup(node)
            for node in BACKUPS:
                cluster.wait_health(node, status="ALIVE")

            count, reads = asyncio.run(run(cluster, args.seconds, args.sessions))
            for name, value in sorted(count.items()):
                print(f"{name}: {value}")

            version = cluster.health("primary")["current_version"]
            for node in BACKUPS:
                cluster.wait_health(node, status="ALIVE", version=version, timeout=20)
            history = [(e["version"], e.get("entry_id")) for e in wal(cluster, "primary")]
            for node in BACKUPS:
                assert [(e["version"], e.get("entry_id")) for e in wal(cluster, node)] == history
            committed = {e["version"]: (e["key"], e["value"]) for e in wal(cluster, "primary")}
            assert all(committed[v] == (key, value) for key, v, value in reads if v)
            assert count["đọc lùi SmartKVClient"] == 0
            print(f"ĐẠT: 3 WAL giống hệt nhau ({version} bản ghi), không lần nào đọc lùi qua SmartKVClient")
        finally:
            cluster.close()


if __name__ == "__main__":
    main()
