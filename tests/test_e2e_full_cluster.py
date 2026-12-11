"""
Kiểm thử tích hợp End-to-End (E2E) toàn cụm 4 tiến trình thật:
  Primary (SV1) + Backup 1 (SV2) + Backup 2 (SV2) + Client Proxy / SmartKVClient SDK (SV3).

Không sử dụng bất kỳ Mock Server nào — mọi node chạy trên tiến trình OS độc lập
với file WAL thật trên ổ đĩa và kết nối HTTP thật qua localhost.
"""

from __future__ import annotations

import importlib.util
import json
import sys
import time
from pathlib import Path

import pytest

from cluster_harness import Cluster, ClusterUnavailable

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[1]


def _load_smart_client_module():
    path = REPO_ROOT / "client_proxy" / "smart_client.py"
    name = "e2e_smart_client"
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


SMART_CLIENT_MOD = _load_smart_client_module()
SmartKVClient = SMART_CLIENT_MOD.SmartKVClient
ClusterUnavailableError = SMART_CLIENT_MOD.ClusterUnavailableError


@pytest.fixture
def full_cluster(tmp_path):
    """Khởi chạy cả 4 tiến trình thật: Primary, Backup 1, Backup 2 và Client Proxy."""
    current = None
    try:
        current = Cluster(tmp_path)
        current.check_runtime()
    except ClusterUnavailable as error:
        if current is not None:
            current.close()
        pytest.skip(f"Môi trường không hỗ trợ socket/tiến trình con: {error}")

    try:
        current.start_primary()
        current.wait_health("primary", status="ALIVE")
        current.start_backup(1)
        current.start_backup(2)
        current.wait_health("backup-1", status="ALIVE")
        current.wait_health("backup-2", status="ALIVE")
        current.start_proxy(READ_TIMEOUT="0.6", CACHE_MODE="read_through", CACHE_TTL="5.0")
        current.wait_health("proxy", status="ALIVE")
        yield current
    finally:
        current.close()


def _wait_all_nodes_version(cluster: Cluster, version: int, timeout: float = 12.0) -> None:
    for node in ("primary", "backup-1", "backup-2"):
        cluster.wait_health(node, status="ALIVE", version=version, timeout=timeout)


def test_e2e_01_smart_client_sdk_crud_tombstone_and_convergence(full_cluster: Cluster):
    """Kiểm chứng thư viện SmartKVClient (Fig. 3-10) trực tiếp trên cụm 3 node lưu trữ thật."""
    with SmartKVClient(
        primary_url=full_cluster.url("primary"),
        backup_urls=[full_cluster.url("backup-1"), full_cluster.url("backup-2")],
        session_id="sdk-e2e-1",
        read_timeout=1.0,
        cache_mode="read_through",
        cache_ttl=5.0,
    ) as kv:
        r1 = kv.put("orgs/ptit/students/01", {"name": "Nguyễn An", "gpa": 3.8}, consistency="SYNC")
        assert r1["status"] == "SUCCESS"
        assert r1.get("entry_id")

        r2 = kv.put("counter", 100, consistency="QUORUM", quorum_w=2)
        assert r2["version"] == r1["version"] + 1

        r3 = kv.put("temp_session", "abc", consistency="ASYNC")
        assert r3["version"] == r2["version"] + 1

        r4 = kv.delete("temp_session", consistency="SYNC")
        assert r4["version"] == r3["version"] + 1

        _wait_all_nodes_version(full_cluster, r4["version"])

        # Đọc qua SDK (bypass_cache=True để đọc từ Backup thật)
        item, meta = kv.get_with_meta("orgs/ptit/students/01", bypass_cache=True)
        assert meta.source == "backup"
        assert item["value"] == {"name": "Nguyễn An", "gpa": 3.8}
        assert item["found"] is True

        deleted_item = kv.get("temp_session", bypass_cache=True)
        assert deleted_item["found"] is False
        assert deleted_item["deleted"] is True
        assert deleted_item["version"] == r4["version"]

        # Xác nhận WAL của Primary và 2 Backup đều chứa cùng chuỗi entry_id
        p_wal = [
            json.loads(line)
            for line in full_cluster.wal_path("primary").read_text(encoding="utf-8").splitlines()
        ]
        b1_wal = [
            json.loads(line)
            for line in full_cluster.wal_path("backup-1").read_text(encoding="utf-8").splitlines()
        ]
        b2_wal = [
            json.loads(line)
            for line in full_cluster.wal_path("backup-2").read_text(encoding="utf-8").splitlines()
        ]
        assert [e["entry_id"] for e in p_wal] == [e["entry_id"] for e in b1_wal]
        assert [e["entry_id"] for e in p_wal] == [e["entry_id"] for e in b2_wal]


def test_e2e_02_split_brain_window_between_timeout_and_ttl_prevented_by_entry_id(tmp_path):
    """
    Chứng minh chốt triệt để lỗ hổng Split-Brain giữa REPLICATE_TIMEOUT (2.0s) và PENDING_TTL (15.0s):
    - Backup 1 chạy với PENDING_TTL=15s (rất dài để heuristic TTL không thể cứu được).
    - SYNC ghi 'ABORTED_A' lỗi 503 khi Backup 2 tắt, nhưng Backup 1 đã lưu pending[2] = ABORTED_A.
    - Bật Backup 2, tạm dừng Backup 1 trong 2.3s (> REPLICATE_TIMEOUT=2.0s nhưng << PENDING_TTL=15s).
    - Ghi QUORUM 'COMMITTED_B' (thành công trên Primary + Backup 2, timeout phía Backup 1).
    - Resume Backup 1 rồi ghi tiếp ASYNC 'C' -> Nhờ entry_id + prev_entry_id, Backup 1 phải huỷ
      ABORTED_A ngay lập tức, catch-up COMMITTED_B từ Primary, cả 3 WAL hội tụ 100%!
    """
    pytest.importorskip("psutil")
    cluster = Cluster(tmp_path)
    try:
        cluster.check_runtime()
        cluster.start_primary()
        cluster.wait_health("primary", status="ALIVE")
        cluster.start_backup(1, PENDING_TTL="15.0")
        cluster.start_backup(2, PENDING_TTL="15.0")
        cluster.wait_health("backup-1", status="ALIVE")
        cluster.wait_health("backup-2", status="ALIVE")

        base = cluster.write("sb-base", "init", consistency="SYNC")
        assert base.status_code == 200
        base_v = base.json()["version"]
        _wait_all_nodes_version(cluster, base_v)

        # Tắt Backup 2, ghi SYNC bị 503 -> Backup 1 giữ pending[base_v + 1] = ABORTED_A
        cluster.stop_backup(2)
        aborted = cluster.write("sb-key", "ABORTED_A", consistency="SYNC")
        assert aborted.status_code == 503
        # Đợi chắc chắn nếu Backup 1 đang xử lý pending
        time.sleep(0.1)

        # Bật lại Backup 2, tạm dừng tiến trình Backup 1 quá REPLICATE_TIMEOUT (2.0s)
        cluster.start_backup(2, PENDING_TTL="15.0")
        cluster.wait_health("backup-2", status="ALIVE", version=base_v)
        cluster.suspend_backup(1)
        try:
            quorum_ok = cluster.write("sb-key", "COMMITTED_B", consistency="QUORUM", quorum_w=2)
            assert quorum_ok.status_code == 200
            v_b = quorum_ok.json()["version"]
            cluster.wait_health("backup-2", status="ALIVE", version=v_b)
            # Giữ Backup 1 tạm dừng > 2.2s để tác vụ late-replicate của Primary chắc chắn timeout
            time.sleep(2.3)
        finally:
            cluster.resume_backup(1)

        # Ghi tiếp ASYNC (trước khi hết PENDING_TTL=15s!) -> prev_entry_id bắt buộc phát hiện mismatch
        after = cluster.write("sb-next", "C", consistency="ASYNC")
        assert after.status_code == 200
        v_c = after.json()["version"]
        _wait_all_nodes_version(cluster, v_c, timeout=15.0)

        for node in ("primary", "backup-1", "backup-2"):
            assert cluster.read(node, "sb-key").json()["value"] == "COMMITTED_B"
            assert cluster.read(node, "sb-next").json()["value"] == "C"

        # Xác nhận WAL của backup-1 tuyệt đối không chứa ABORTED_A
        b1_wal = [
            json.loads(line)
            for line in cluster.wal_path("backup-1").read_text(encoding="utf-8").splitlines()
        ]
        assert not any(e.get("value") == "ABORTED_A" for e in b1_wal)
    finally:
        cluster.close()


def test_e2e_03_read_your_writes_under_real_async_replication_lag(full_cluster: Cluster):
    """
    So sánh trực tiếp Raw Read vs Smart Client Proxy trên cụm 4 tiến trình thật khi Backup lag:
    - Tiêm độ trễ replicate 2.5s trên Backup 2 và chặn replicate tạm trên Backup 1.
    - Ghi ASYNC qua Proxy -> Raw Read vào Backup 2 thấy dữ liệu cũ/thiếu, còn Smart Proxy
      từ chối Backup cũ (X-Stale-Rejected=true) và trả đúng dữ liệu vừa ghi (RYW).
    """
    full_cluster.set_backup_faults(1, fail_replicate=True)
    full_cluster.set_backup_faults(2, replicate_delay_ms=2500)

    headers = {"X-Session-ID": "e2e-ryw"}
    w_resp = full_cluster.request(
        "proxy",
        "POST",
        "/api/v1/write",
        headers=headers,
        json={"operation": "PUT", "key": "ryw_e2e", "value": "fresh_e2e", "consistency": "ASYNC"},
    )
    assert w_resp.status_code == 200
    v_new = w_resp.json()["version"]

    # Raw Read trực tiếp vào Backup 2 đang lag -> CHƯA CÓ dữ liệu mới!
    raw_b2 = full_cluster.read("backup-2", "ryw_e2e").json()
    assert raw_b2["node_version"] < v_new
    assert raw_b2["found"] is False

    # Smart Proxy Read (bypass_cache=true để kiểm chứng lọc replica cũ) -> TỪ CHỐI stale & trả fresh!
    smart_r = full_cluster.request(
        "proxy",
        "GET",
        "/api/v1/read/ryw_e2e",
        headers=headers,
        params={"bypass_cache": "true"},
    )
    assert smart_r.status_code == 200
    assert smart_r.headers.get("X-Stale-Rejected") == "true"
    assert smart_r.headers.get("X-Proxy-Source") == "primary"
    assert smart_r.json()["value"] == "fresh_e2e"
    assert smart_r.json()["node_version"] >= v_new

    # Gỡ lỗi & cho Backup bắt kịp
    full_cluster.set_backup_faults(1, fail_replicate=False)
    full_cluster.set_backup_faults(2, replicate_delay_ms=0)
    full_cluster.request("backup-1", "POST", "/api/v1/debug/catchup")
    full_cluster.request("backup-2", "POST", "/api/v1/debug/catchup")
    _wait_all_nodes_version(full_cluster, v_new)


def test_e2e_04_monotonic_reads_under_real_asymmetric_backup_lag(full_cluster: Cluster):
    """
    Backup 1 cập nhật nhanh, Backup 2 bị đóng băng ở version cũ:
    Phiên chỉ-đọc sau khi quan sát v_new ở Backup 1 tuyệt đối không bị lùi về v_old khi
    Round-Robin quay sang Backup 2.
    """
    init_w = full_cluster.request(
        "proxy",
        "POST",
        "/api/v1/write",
        headers={"X-Session-ID": "writer"},
        json={"operation": "PUT", "key": "mr_key", "value": "v_old", "consistency": "SYNC"},
    )
    assert init_w.status_code == 200
    v_old = init_w.json()["version"]
    _wait_all_nodes_version(full_cluster, v_old)

    # Đóng băng Backup 2 tại v_old, ghi tiếp ASYNC để Backup 1 lên v_new
    full_cluster.set_backup_faults(2, fail_replicate=True)
    upd_w = full_cluster.request(
        "proxy",
        "POST",
        "/api/v1/write",
        headers={"X-Session-ID": "writer"},
        json={"operation": "PUT", "key": "mr_key", "value": "v_new", "consistency": "ASYNC"},
    )
    assert upd_w.status_code == 200
    v_new = upd_w.json()["version"]
    full_cluster.wait_health("backup-1", status="ALIVE", version=v_new)
    assert full_cluster.health("backup-2")["current_version"] == v_old

    # Phiên chỉ-đọc mới (chưa từng ghi gì)
    reader_h = {"X-Session-ID": "e2e-monotonic-reader"}
    # Đọc cho tới khi quan sát v_new (từ backup-1)
    observed = 0
    for _ in range(3):
        r = full_cluster.request(
            "proxy",
            "GET",
            "/api/v1/read/mr_key",
            headers=reader_h,
            params={"bypass_cache": "true"},
        )
        assert r.status_code == 200
        observed = max(observed, r.json()["node_version"])
        if observed >= v_new:
            break
    assert observed >= v_new

    # 4 lần đọc liên tiếp sau đó: tuyệt đối không bao giờ lùi về v_old từ backup-2!
    for _ in range(4):
        r = full_cluster.request(
            "proxy",
            "GET",
            "/api/v1/read/mr_key",
            headers=reader_h,
            params={"bypass_cache": "true"},
        )
        assert r.status_code == 200
        body = r.json()
        assert body["node_version"] >= v_new
        assert body["value"] == "v_new"
        assert body["node_id"] != "backup-2"

    full_cluster.set_backup_faults(2, fail_replicate=False)
    full_cluster.request("backup-2", "POST", "/api/v1/debug/catchup")
    _wait_all_nodes_version(full_cluster, v_new)


def test_e2e_05_crash_recovery_catchup_and_proxy_failover_during_503(full_cluster: Cluster):
    """
    Giết thật tiến trình Backup 1 -> Ghi 8 PUT + 2 DELETE qua Proxy -> Bật lại Backup 1 với
    CATCHUP_DELAY_MS=1200 -> Proxy gặp 503 NODE_CATCHING_UP tự failover sang Backup 2 ->
    Sau khi bắt kịp, Backup 1 có đủ 10 thao tác (cả Tombstone) khớp hoàn toàn với Primary.
    """
    full_cluster.stop_backup(1)
    headers = {"X-Session-ID": "e2e-crash"}
    for i in range(8):
        mode = "QUORUM" if i % 4 == 0 else "ASYNC"
        resp = full_cluster.request(
            "proxy",
            "POST",
            "/api/v1/write",
            headers=headers,
            json={"operation": "PUT", "key": f"rec_{i}", "value": f"val_{i}", "consistency": mode},
        )
        assert resp.status_code == 200

    for i in (0, 1):
        resp = full_cluster.request(
            "proxy",
            "POST",
            "/api/v1/write",
            headers=headers,
            json={"operation": "DELETE", "key": f"rec_{i}", "consistency": "ASYNC"},
        )
        assert resp.status_code == 200

    target_v = full_cluster.health("primary")["current_version"]
    full_cluster.wait_health("backup-2", status="ALIVE", version=target_v)

    # Khởi động lại Backup 1 với độ trễ catch-up 1.2s để test Proxy failover qua 503 NODE_CATCHING_UP
    full_cluster.start_backup(1, CATCHUP_DELAY_MS="1200")
    full_cluster.wait_health("backup-1", status="CATCHING_UP", timeout=5.0)

    # Đọc 2 lần qua Proxy trong lúc Backup 1 đang trả 503 -> phải luôn thành công nhờ Failover!
    for _ in range(2):
        r = full_cluster.request(
            "proxy",
            "GET",
            "/api/v1/read/rec_7",
            headers=headers,
            params={"bypass_cache": "true"},
        )
        assert r.status_code == 200
        assert r.json()["value"] == "val_7"
        assert r.json()["node_id"] in ("backup-2", "primary")

    # Chờ Backup 1 catch-up xong và kiểm tra cả PUT lẫn DELETE tombstone
    full_cluster.wait_health("backup-1", status="ALIVE", version=target_v, timeout=15.0)
    assert full_cluster.read("backup-1", "rec_7").json()["value"] == "val_7"
    del_item = full_cluster.read("backup-1", "rec_0").json()
    assert del_item["found"] is False
    assert del_item["deleted"] is True


def test_e2e_06_read_through_cache_invalidation_ttl_and_no_stale_fabrication(tmp_path):
    """Kiểm chứng Read-Through Cache thật (0-RTT hit, invalidation, TTL) & chống giả mạo node_version."""
    cluster = Cluster(tmp_path)
    try:
        cluster.check_runtime()
        cluster.start_primary()
        cluster.wait_health("primary", status="ALIVE")
        cluster.start_backup(1)
        cluster.start_backup(2)
        cluster.wait_health("backup-1", status="ALIVE")
        cluster.wait_health("backup-2", status="ALIVE")
        cluster.start_proxy(READ_TIMEOUT="0.6", CACHE_MODE="read_through", CACHE_TTL="0.6")
        cluster.wait_health("proxy", status="ALIVE")

        h = {"X-Session-ID": "cache-e2e"}
        w1 = cluster.request(
            "proxy",
            "POST",
            "/api/v1/write",
            headers=h,
            json={"operation": "PUT", "key": "ck", "value": "v1", "consistency": "SYNC"},
        )
        assert w1.status_code == 200
        _wait_all_nodes_version(cluster, w1.json()["version"])

        # Lần đọc ngay sau khi ghi -> ăn Read-Through Cache
        r_hit = cluster.request("proxy", "GET", "/api/v1/read/ck", headers=h)
        assert r_hit.status_code == 200
        assert r_hit.headers.get("X-Proxy-Source") == "local_cache"
        assert r_hit.headers.get("X-Cache-Hit") == "true"
        assert r_hit.json()["value"] == "v1"

        # Ghi đè -> cache cập nhật ngay lập tức
        w2 = cluster.request(
            "proxy",
            "POST",
            "/api/v1/write",
            headers=h,
            json={"operation": "PUT", "key": "ck", "value": "v2", "consistency": "SYNC"},
        )
        assert w2.status_code == 200
        _wait_all_nodes_version(cluster, w2.json()["version"])
        r_hit2 = cluster.request("proxy", "GET", "/api/v1/read/ck", headers=h)
        assert r_hit2.headers.get("X-Proxy-Source") == "local_cache"
        assert r_hit2.json()["value"] == "v2"

        # Đợi hết TTL (0.6s) -> tự đọc lại từ Backup thật
        time.sleep(0.7)
        r_fresh = cluster.request("proxy", "GET", "/api/v1/read/ck", headers=h)
        assert r_fresh.status_code == 200
        assert r_fresh.headers.get("X-Proxy-Source") == "backup"
        assert r_fresh.headers.get("X-Cache-Hit") == "false"

        # Client khác ghi đè `ck` trực tiếp trên Primary -> phiên `cache-e2e` ghi key khác -> dừng cả cụm
        foreign = cluster.write("ck", "FOREIGN_NEW", consistency="SYNC")
        assert foreign.status_code == 200
        _wait_all_nodes_version(cluster, foreign.json()["version"])

        w_other = cluster.request(
            "proxy",
            "POST",
            "/api/v1/write",
            headers=h,
            json={"operation": "PUT", "key": "other_k", "value": "x", "consistency": "SYNC"},
        )
        assert w_other.status_code == 200

        cluster.stop_backup(1)
        cluster.stop_backup(2)
        cluster.stop_primary()

        # Proxy tuyệt đối KHÔNG được trả `v2` cũ từ cache giả mạo node_version mới -> phải trả 503!
        r_stale_guard = cluster.request("proxy", "GET", "/api/v1/read/ck", headers=h)
        assert r_stale_guard.status_code == 503
    finally:
        cluster.close()


def test_e2e_07_timeout_failover_and_primary_down_read_availability(full_cluster: Cluster):
    """
    1. Backup 1 chậm vượt READ_TIMEOUT (1.5s > 0.6s) -> Proxy tự chuyển sang Backup 2.
    2. Primary sập hẳn -> Write trả 503 PRIMARY_UNREACHABLE, nhưng Read vẫn 200 OK từ Backup (HA).
    3. Primary khởi động lại -> khôi phục WAL và tiếp tục nhận Write bình thường.
    """
    h = {"X-Session-ID": "e2e-ha"}
    w = full_cluster.request(
        "proxy",
        "POST",
        "/api/v1/write",
        headers=h,
        json={"operation": "PUT", "key": "ha_key", "value": "always_readable", "consistency": "SYNC"},
    )
    assert w.status_code == 200
    v = w.json()["version"]
    _wait_all_nodes_version(full_cluster, v)

    # Tiêm read timeout trên Backup 1
    full_cluster.set_backup_faults(1, read_delay_ms=1500)
    for _ in range(2):
        r = full_cluster.request(
            "proxy",
            "GET",
            "/api/v1/read/ha_key",
            headers=h,
            params={"bypass_cache": "true"},
        )
        assert r.status_code == 200
        assert r.json()["node_id"] == "backup-2"
        assert r.json()["value"] == "always_readable"
    full_cluster.set_backup_faults(1, read_delay_ms=0)

    # Giết hẳn Primary thật -> Write báo 503, nhưng Read vẫn thành công từ Backup (High Availability)
    full_cluster.stop_primary()
    w_down = full_cluster.request(
        "proxy",
        "POST",
        "/api/v1/write",
        headers=h,
        json={"operation": "PUT", "key": "fail_w", "value": "no", "consistency": "SYNC"},
    )
    # 504 khi kết nối keep-alive cũ đứt giữa chừng: client không biết Primary đã ghi hay chưa
    assert w_down.status_code in (503, 504)

    r_ha = full_cluster.request(
        "proxy",
        "GET",
        "/api/v1/read/ha_key",
        headers=h,
        params={"bypass_cache": "true"},
    )
    assert r_ha.status_code == 200
    assert r_ha.json()["value"] == "always_readable"
    assert r_ha.json()["node_id"] in ("backup-1", "backup-2")

    # Khởi động lại Primary -> khôi phục đúng version v từ primary_wal.jsonl và ghi tiếp được
    full_cluster.start_primary()
    full_cluster.wait_health("primary", status="ALIVE", version=v)
    w_recover = full_cluster.request(
        "proxy",
        "POST",
        "/api/v1/write",
        headers=h,
        json={"operation": "PUT", "key": "after_primary_restart", "value": "ok", "consistency": "SYNC"},
    )
    assert w_recover.status_code == 200
    assert w_recover.json()["version"] == v + 1
