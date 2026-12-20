"""Bộ kiểm thử độc lập toàn diện cho Primary Coordinator Node (SV1).

Mỗi bài kiểm thử tự khởi tạo dữ liệu sạch từ version=0 (có thể chạy lẻ bất kỳ ca nào
bằng `pytest tests/test_primary_comprehensive.py -k <tên_test>` hoặc đảo thứ tự tuỳ ý).
"""

import os
import sys
import json
import time
import shutil
import tempfile
import unittest
import unittest.mock
from typing import List

import httpx

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(TESTS_DIR)
PRIMARY_DIR = os.path.join(REPO_ROOT, "primary_node")

if TESTS_DIR not in sys.path:
    sys.path.insert(0, TESTS_DIR)
if PRIMARY_DIR not in sys.path:
    sys.path.insert(0, PRIMARY_DIR)

from mock_backup import create_mock_backup_app
from test_helpers import (
    ServerHandle,
    find_free_port,
    reset_mock_backup_state,
    reset_primary_module_state,
)


class TestPrimaryNodeComprehensive(unittest.TestCase):
    temp_dir: str = ""
    b1_port: int = 0
    b2_port: int = 0
    primary_port: int = 0
    b1_app = None
    b2_app = None
    b1_handle: ServerHandle = None  # type: ignore
    b2_handle: ServerHandle = None  # type: ignore
    primary_handle: ServerHandle = None  # type: ignore
    primary_url: str = ""

    @classmethod
    def setUpClass(cls):
        cls.temp_dir = tempfile.mkdtemp(prefix="kv_primary_test_")
        cls.b1_port = find_free_port()
        cls.b2_port = find_free_port()
        cls.primary_port = find_free_port()
        cls.primary_url = f"http://127.0.0.1:{cls.primary_port}"

        os.environ["NODE_ID"] = "primary"
        os.environ["PORT"] = str(cls.primary_port)
        os.environ["REPLICAS"] = (
            f"http://127.0.0.1:{cls.b1_port},http://127.0.0.1:{cls.b2_port}"
        )
        os.environ["DEFAULT_QUORUM_W"] = "2"
        os.environ["DATA_DIR"] = cls.temp_dir

        global cfg, repl_mod, main_mod
        while PRIMARY_DIR in sys.path:
            sys.path.remove(PRIMARY_DIR)
        sys.path.insert(0, PRIMARY_DIR)
        sys.modules.pop("config", None)
        sys.modules.pop("replication", None)
        sys.modules.pop("main", None)
        import config as cfg
        import replication as repl_mod
        import main as main_mod

        cls.b1_app = create_mock_backup_app("backup-1", primary_url=cls.primary_url)
        cls.b2_app = create_mock_backup_app("backup-2", primary_url=cls.primary_url)

        cls.b1_handle = ServerHandle(cls.b1_app, "127.0.0.1", cls.b1_port)
        cls.b2_handle = ServerHandle(cls.b2_app, "127.0.0.1", cls.b2_port)
        cls.b1_handle.start()
        cls.b2_handle.start()

        cls.primary_handle = ServerHandle(main_mod.app, "127.0.0.1", cls.primary_port)
        cls.primary_handle.start()

    @classmethod
    def tearDownClass(cls):
        if cls.primary_handle is not None:
            cls.primary_handle.stop()
        if cls.b1_handle is not None:
            cls.b1_handle.stop()
        if cls.b2_handle is not None:
            cls.b2_handle.stop()
        if cls.temp_dir and os.path.exists(cls.temp_dir):
            shutil.rmtree(cls.temp_dir, ignore_errors=True)

    def _wait_backups_reach(self, target_version: int, timeout: float = 3.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            v1 = self.b1_app.state.mock_state.current_version
            v2 = self.b2_app.state.mock_state.current_version
            if v1 >= target_version and v2 >= target_version:
                return
            time.sleep(0.03)
        self.fail(
            f"Backups chưa đạt version={target_version} trong {timeout}s "
            f"(b1={self.b1_app.state.mock_state.current_version}, "
            f"b2={self.b2_app.state.mock_state.current_version})"
        )

    def setUp(self):
        # Đảm bảo MỌI ca kiểm thử đều độc lập 100%, bắt đầu từ version=0 sạch hoàn toàn
        reset_mock_backup_state(self.b1_app)
        reset_mock_backup_state(self.b2_app)
        reset_primary_module_state(main_mod, cfg.WAL_FILE)

    def test_01_initial_health_clean(self):
        r = httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0)
        self.assertEqual(r.status_code, 200)
        data = r.json()
        self.assertEqual(data["status"], "ALIVE")
        self.assertEqual(data["node_id"], "primary")
        self.assertEqual(data["role"], "PRIMARY")
        self.assertEqual(data["current_version"], 0)
        self.assertEqual(len(data["backups"]), 2)

    def test_02_write_modes_sync_quorum_async_and_read(self):
        # SYNC (3/3)
        r_sync = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "k_sync", "value": "v1", "consistency": "SYNC"},
            timeout=3.0,
        )
        self.assertEqual(r_sync.status_code, 200)
        d_sync = r_sync.json()
        self.assertEqual(d_sync["version"], 1)
        self.assertEqual(d_sync["acks"], 3)
        self.assertEqual(set(d_sync["replicated_nodes"]), {"primary", "backup-1", "backup-2"})

        # QUORUM (W=2)
        r_quorum = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={
                "operation": "PUT",
                "key": "k_quorum",
                "value": "v2",
                "consistency": "QUORUM",
                "quorum_w": 2,
            },
            timeout=3.0,
        )
        self.assertEqual(r_quorum.status_code, 200)
        d_quorum = r_quorum.json()
        self.assertEqual(d_quorum["version"], 2)
        self.assertGreaterEqual(d_quorum["acks"], 2)

        # ASYNC (acks=1 ngay lập tức)
        r_async = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "k_async", "value": "v3", "consistency": "ASYNC"},
            timeout=3.0,
        )
        self.assertEqual(r_async.status_code, 200)
        d_async = r_async.json()
        self.assertEqual(d_async["version"], 3)
        self.assertEqual(d_async["acks"], 1)
        self.assertEqual(d_async["replicated_nodes"], ["primary"])

        self._wait_backups_reach(3)

        r_read = httpx.get(f"{self.primary_url}/api/v1/read/k_sync", timeout=2.0).json()
        self.assertEqual(r_read["value"], "v1")
        self.assertEqual(r_read["version"], 1)
        self.assertEqual(r_read["node_version"], 3)
        self.assertTrue(r_read["found"])
        self.assertFalse(r_read["deleted"])

        r_miss = httpx.get(f"{self.primary_url}/api/v1/read/never_existed", timeout=2.0).json()
        self.assertIsNone(r_miss["value"])
        self.assertEqual(r_miss["version"], 0)
        self.assertEqual(r_miss["node_version"], 3)
        self.assertFalse(r_miss["found"])
        self.assertFalse(r_miss["deleted"])

    def test_03_delete_tombstone_and_hierarchical_json_values(self):
        # Tự tạo khóa trước khi xoá (độc lập hoàn toàn với test_02)
        r_put = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "k_sync", "value": "to_delete", "consistency": "SYNC"},
            timeout=3.0,
        )
        self.assertEqual(r_put.status_code, 200)

        r_del = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "DELETE", "key": "k_sync", "consistency": "SYNC"},
            timeout=3.0,
        )
        self.assertEqual(r_del.status_code, 200)
        v_del = r_del.json()["version"]

        r_after = httpx.get(f"{self.primary_url}/api/v1/read/k_sync", timeout=2.0).json()
        self.assertIsNone(r_after["value"])
        self.assertEqual(r_after["version"], v_del)
        self.assertFalse(r_after["found"])
        self.assertTrue(r_after["deleted"])

        complex_val = {"name": "Nguyễn Văn Á", "age": 21, "active": True}
        r_hier = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={
                "operation": "PUT",
                "key": "users/101/profile",
                "value": complex_val,
                "consistency": "SYNC",
            },
            timeout=3.0,
        )
        self.assertEqual(r_hier.status_code, 200)
        r_read_hier = httpx.get(
            f"{self.primary_url}/api/v1/read/users/101/profile", timeout=2.0
        ).json()
        self.assertEqual(r_read_hier["key"], "users/101/profile")
        self.assertEqual(r_read_hier["value"], complex_val)
        self.assertTrue(r_read_hier["found"])

        r_num = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "counter", "value": 42, "consistency": "SYNC"},
            timeout=3.0,
        )
        self.assertEqual(r_num.status_code, 200)
        self.assertEqual(
            httpx.get(f"{self.primary_url}/api/v1/read/counter", timeout=2.0).json()["value"],
            42,
        )
        self._wait_backups_reach(r_num.json()["version"])

    def test_04_input_validation_400(self):
        v_before = httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0).json()[
            "current_version"
        ]
        bad_payloads = [
            {"operation": "UPSERT", "key": "a", "value": "1"},
            {"operation": "PUT", "key": "a"},
            {"operation": "PUT", "key": "", "value": "1"},
            {"operation": "PUT", "key": "a", "value": "1", "consistency": "LINEAR"},
            {"operation": "PUT", "key": "a", "value": "1", "consistency": "QUORUM", "quorum_w": 0},
            {"operation": "PUT", "key": "a", "value": "1", "consistency": "QUORUM", "quorum_w": 99},
        ]
        for payload in bad_payloads:
            resp = httpx.post(f"{self.primary_url}/api/v1/write", json=payload, timeout=2.0)
            self.assertEqual(resp.status_code, 400, f"Payload phải trả 400: {payload}")

        r_empty_read = httpx.get(f"{self.primary_url}/api/v1/read/", timeout=2.0)
        self.assertEqual(r_empty_read.status_code, 400)

        v_after = httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0).json()[
            "current_version"
        ]
        self.assertEqual(v_before, v_after)

    def test_05_sync_fails_503_no_dirty_commit(self):
        v_before = httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0).json()[
            "current_version"
        ]
        self.b2_app.state.mock_state.fail_replicate = True

        resp = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "dirty_sync", "value": "should_abort", "consistency": "SYNC"},
            timeout=4.0,
        )
        self.assertEqual(resp.status_code, 503)
        detail = resp.json()["detail"]
        self.assertEqual(detail["status"], "WRITE_FAILED")
        self.assertEqual(detail["mode"], "SYNC")
        self.assertEqual(detail["required_acks"], 3)
        self.assertGreaterEqual(detail["actual_acks"], 1)
        self.assertLess(detail["actual_acks"], 3)

        v_after = httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0).json()[
            "current_version"
        ]
        self.assertEqual(v_after, v_before)
        r_read = httpx.get(f"{self.primary_url}/api/v1/read/dirty_sync", timeout=2.0).json()
        self.assertFalse(r_read["found"])

    def test_06_quorum_early_return_and_late_commit(self):
        self.b2_app.state.mock_state.delay_sec = 1.5
        t0 = time.perf_counter()
        resp = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={
                "operation": "PUT",
                "key": "fast_quorum",
                "value": "early_ok",
                "consistency": "QUORUM",
                "quorum_w": 2,
            },
            timeout=3.0,
        )
        elapsed = time.perf_counter() - t0
        self.assertEqual(resp.status_code, 200)
        self.assertLess(
            elapsed,
            1.0,  # Backup 2 chậm 1.5 s; chừa phần tạo HTTP client trên máy chậm
            f"QUORUM bị chặn chờ Backup chậm quá lâu ({elapsed:.3f}s thay vì < 1.0s)",
        )
        v_ok = resp.json()["version"]

        self._wait_backups_reach(v_ok, timeout=3.0)
        b2_read = httpx.get(
            f"http://127.0.0.1:{self.b2_port}/api/v1/read/fast_quorum", timeout=2.0
        ).json()
        self.assertEqual(b2_read["value"], "early_ok")
        self.assertEqual(b2_read["node_version"], v_ok)

    def test_07_quorum_fails_503_when_both_backups_down(self):
        v_before = httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0).json()[
            "current_version"
        ]
        self.b1_app.state.mock_state.fail_replicate = True
        self.b2_app.state.mock_state.fail_replicate = True

        resp = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={
                "operation": "PUT",
                "key": "both_down",
                "value": "abort_me",
                "consistency": "QUORUM",
                "quorum_w": 2,
            },
            timeout=4.0,
        )
        self.assertEqual(resp.status_code, 503)
        self.assertEqual(resp.json()["detail"]["actual_acks"], 1)
        self.assertEqual(
            httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0).json()[
                "current_version"
            ],
            v_before,
        )

    def test_08_split_brain_503_followed_by_async(self):
        v_before = httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0).json()[
            "current_version"
        ]
        target_v = v_before + 1

        self.b2_app.state.mock_state.fail_replicate = True
        r_abort = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={
                "operation": "PUT",
                "key": "split_key",
                "value": "BAD_ABORTED",
                "consistency": "SYNC",
            },
            timeout=4.0,
        )
        self.assertEqual(r_abort.status_code, 503)
        if target_v not in self.b1_app.state.mock_state.pending:
            self.b1_app.state.mock_state.pending[target_v] = {
                "version": target_v,
                "commit_version": v_before,
                "operation": "PUT",
                "key": "split_key",
                "value": "BAD_ABORTED",
                "timestamp": time.time(),
                "entry_id": "forced-aborted-id",
            }
        self.assertEqual(self.b1_app.state.mock_state.current_version, v_before)

        self.b2_app.state.mock_state.fail_replicate = False
        r_async = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={
                "operation": "PUT",
                "key": "split_key",
                "value": "GOOD_ASYNC",
                "consistency": "ASYNC",
            },
            timeout=3.0,
        )
        self.assertEqual(r_async.status_code, 200)
        self.assertEqual(r_async.json()["version"], target_v)

        self._wait_backups_reach(target_v, timeout=3.0)

        p_val = httpx.get(f"{self.primary_url}/api/v1/read/split_key", timeout=2.0).json()
        b1_val = httpx.get(
            f"http://127.0.0.1:{self.b1_port}/api/v1/read/split_key", timeout=2.0
        ).json()
        b2_val = httpx.get(
            f"http://127.0.0.1:{self.b2_port}/api/v1/read/split_key", timeout=2.0
        ).json()

        self.assertEqual(p_val["value"], "GOOD_ASYNC")
        self.assertEqual(b1_val["value"], "GOOD_ASYNC")
        self.assertEqual(b2_val["value"], "GOOD_ASYNC")
        self.assertNotIn(target_v, self.b1_app.state.mock_state.pending)

    def test_09_fifo_ordering_async_mixed_with_sync(self):
        self.b1_app.state.mock_state.delay_sec = 0.03
        self.b2_app.state.mock_state.delay_sec = 0.03

        versions: List[int] = []
        for i in range(4):
            r = httpx.post(
                f"{self.primary_url}/api/v1/write",
                json={"operation": "PUT", "key": "seq_k", "value": f"a_{i}", "consistency": "ASYNC"},
                timeout=3.0,
            )
            self.assertEqual(r.status_code, 200)
            versions.append(r.json()["version"])

        r_sync = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "seq_k", "value": "sync_final", "consistency": "SYNC"},
            timeout=5.0,
        )
        self.assertEqual(r_sync.status_code, 200)
        versions.append(r_sync.json()["version"])

        self._wait_backups_reach(versions[-1], timeout=4.0)

        for name, order in (
            ("backup-1", self.b1_app.state.mock_state.replicate_order),
            ("backup-2", self.b2_app.state.mock_state.replicate_order),
        ):
            self.assertEqual(
                order,
                versions,
                f"Thứ tự nhận version trên {name} bị đảo lộn: {order} != {versions}",
            )

    def test_10_catch_up_endpoint_only_committed(self):
        # Tự tạo 3 bản ghi hợp lệ + 1 bản ghi bị 503 ở giữa (độc lập hoàn toàn)
        for i in range(1, 4):
            r = httpx.post(
                f"{self.primary_url}/api/v1/write",
                json={"operation": "PUT", "key": f"cu_k_{i}", "value": f"v_{i}", "consistency": "SYNC"},
                timeout=3.0,
            )
            self.assertEqual(r.status_code, 200)

        self.b2_app.state.mock_state.fail_replicate = True
        r_fail = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "bad_cu", "value": "BAD_ABORTED", "consistency": "SYNC"},
            timeout=3.0,
        )
        self.assertEqual(r_fail.status_code, 503)
        self.b2_app.state.mock_state.fail_replicate = False

        resp = httpx.get(
            f"{self.primary_url}/api/v1/catch-up", params={"from_version": 1}, timeout=2.0
        )
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        entries = data["entries"]
        self.assertEqual(data["missed_count"], len(entries))
        expected_versions = list(range(2, data["current_primary_version"] + 1))
        self.assertEqual([e["version"] for e in entries], expected_versions)
        for e in entries:
            self.assertNotEqual(e.get("value"), "BAD_ABORTED")
            self.assertTrue(e.get("entry_id"))

    def test_11_wal_recovery_and_utf8_truncation(self):
        # Tự tạo dữ liệu tiếng Việt & Tombstone trước khi dừng Primary
        complex_val = {"name": "Nguyễn Văn Á", "age": 21, "active": True}
        httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "users/101/profile", "value": complex_val, "consistency": "SYNC"},
            timeout=3.0,
        )
        httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "k_sync", "value": "temp", "consistency": "SYNC"},
            timeout=3.0,
        )
        httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "DELETE", "key": "k_sync", "consistency": "SYNC"},
            timeout=3.0,
        )

        health_before = httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0).json()
        expected_v = health_before["current_version"]
        self.assertEqual(expected_v, 3)

        self.primary_handle.stop()

        wal_path = cfg.WAL_FILE
        with open(wal_path, "rb") as f:
            original_size = len(f.read())

        torn_line = json.dumps(
            {
                "version": expected_v + 1,
                "commit_version": expected_v,
                "operation": "PUT",
                "key": "torn",
                "value": "Nguyễn Văn Á",
            },
            ensure_ascii=False,
        ).encode("utf-8")
        cut_idx = torn_line.rfind("Á".encode("utf-8")) + 1
        torn_prefix = torn_line[:cut_idx]
        with open(wal_path, "ab") as f:
            f.write(torn_prefix)

        self.__class__.primary_handle = ServerHandle(
            main_mod.app, "127.0.0.1", self.primary_port
        )
        self.__class__.primary_handle.start()

        health_after = httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0).json()
        self.assertEqual(health_after["current_version"], expected_v)

        with open(wal_path, "rb") as f:
            repaired_size = len(f.read())
        self.assertEqual(repaired_size, original_size)

        r_hier = httpx.get(
            f"{self.primary_url}/api/v1/read/users/101/profile", timeout=2.0
        ).json()
        self.assertEqual(r_hier["value"]["name"], "Nguyễn Văn Á")
        r_del = httpx.get(f"{self.primary_url}/api/v1/read/k_sync", timeout=2.0).json()
        self.assertTrue(r_del["deleted"])
        self.assertFalse(r_del["found"])

    def test_12_wal_midfile_corruption_raises_runtime_error(self):
        bad_wal_dir = tempfile.mkdtemp(prefix="kv_bad_wal_")
        orig_data_dir = main_mod.DATA_DIR
        orig_wal_file = main_mod.WAL_FILE
        try:
            bad_wal = os.path.join(bad_wal_dir, "primary_wal.jsonl")
            with open(bad_wal, "w", encoding="utf-8") as f:
                f.write('{"version": 1, "operation": "PUT", "key": "a", "value": "1"}\n')
                f.write('{"version": 2, BROKEN_MID_FILE\n')
                f.write('{"version": 3, "operation": "PUT", "key": "b", "value": "2"}\n')

            main_mod.DATA_DIR = bad_wal_dir
            main_mod.WAL_FILE = bad_wal
            with self.assertRaises(RuntimeError):
                main_mod.load_wal_from_disk()
        finally:
            main_mod.DATA_DIR = orig_data_dir
            main_mod.WAL_FILE = orig_wal_file
            main_mod.load_wal_from_disk()
            shutil.rmtree(bad_wal_dir, ignore_errors=True)

    def test_14_wal_last_line_missing_newline_keeps_committed_entries(self):
        wal_dir = tempfile.mkdtemp(prefix="kv_wal_newline_")
        orig_data_dir, orig_wal_file = main_mod.DATA_DIR, main_mod.WAL_FILE
        try:
            main_mod.DATA_DIR = wal_dir
            main_mod.WAL_FILE = os.path.join(wal_dir, "primary_wal.jsonl")
            with open(main_mod.WAL_FILE, "wb") as f:
                f.write(b'{"version": 1, "operation": "PUT", "key": "a", "value": 1}\n')
                f.write(b'{"version": 2, "operation": "PUT", "key": "b", "value": 2}')
            main_mod.load_wal_from_disk()
            self.assertEqual(main_mod.current_version, 2)

            main_mod.append_wal_to_disk({"version": 3, "operation": "PUT", "key": "c", "value": 3})
            main_mod.load_wal_from_disk()
            self.assertEqual(main_mod.current_version, 3)
        finally:
            main_mod.DATA_DIR, main_mod.WAL_FILE = orig_data_dir, orig_wal_file
            main_mod.load_wal_from_disk()
            shutil.rmtree(wal_dir, ignore_errors=True)

    def test_15_value_that_is_not_standard_json_is_rejected_before_commit(self):
        """NaN/surrogate lọt vào log từng làm /catch-up lỗi 500 vĩnh viễn."""
        health = f"{self.primary_url}/api/v1/health"
        before = httpx.get(health, timeout=2.0).json()["current_version"]
        for raw in ("NaN", "1e999", '{"a": [Infinity]}', '"\\ud800"'):
            r = httpx.post(
                f"{self.primary_url}/api/v1/write",
                content='{"operation": "PUT", "key": "x", "consistency": "ASYNC", "value": %s}' % raw,
                headers={"Content-Type": "application/json"},
                timeout=5.0,
            )
            self.assertEqual(r.status_code, 400, raw)
        self.assertEqual(httpx.get(health, timeout=2.0).json()["current_version"], before)
        r = httpx.get(f"{self.primary_url}/api/v1/catch-up", params={"from_version": 0}, timeout=5.0)
        self.assertEqual(r.status_code, 200)

    def test_16_failed_wal_append_leaves_no_partial_record(self):
        wal_dir = tempfile.mkdtemp(prefix="kv_wal_partial_")
        orig_data_dir, orig_wal_file = main_mod.DATA_DIR, main_mod.WAL_FILE
        entry = {"version": 1, "operation": "PUT", "key": "a", "value": 1}
        try:
            main_mod.DATA_DIR = wal_dir
            main_mod.WAL_FILE = os.path.join(wal_dir, "primary_wal.jsonl")
            with unittest.mock.patch.object(main_mod.os, "fsync", side_effect=OSError("đĩa lỗi")):
                with self.assertRaises(OSError):
                    main_mod.append_wal_to_disk(entry)
            # Ghi lại cùng version sau khi đĩa hồi phục
            main_mod.append_wal_to_disk(entry)
            main_mod.append_wal_to_disk({**entry, "version": 2})
            main_mod.load_wal_from_disk()
            self.assertEqual(main_mod.current_version, 2)
        finally:
            main_mod.DATA_DIR, main_mod.WAL_FILE = orig_data_dir, orig_wal_file
            main_mod.load_wal_from_disk()
            shutil.rmtree(wal_dir, ignore_errors=True)

    def test_13_entry_id_and_async_queue_coalescing_prevent_split_brain(self):
        v_before = httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0).json()[
            "current_version"
        ]
        target_v = v_before + 1

        self.b2_app.state.mock_state.fail_replicate = True
        r_abort = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={
                "operation": "PUT",
                "key": "coalesce_key",
                "value": "BAD_COALESCE",
                "consistency": "SYNC",
            },
            timeout=4.0,
        )
        self.assertEqual(r_abort.status_code, 503)
        if target_v not in self.b1_app.state.mock_state.pending:
            self.b1_app.state.mock_state.pending[target_v] = {
                "version": target_v,
                "commit_version": v_before,
                "operation": "PUT",
                "key": "coalesce_key",
                "value": "BAD_COALESCE",
                "timestamp": time.time(),
                "entry_id": "aborted-coalesce-id",
            }

        self.b2_app.state.mock_state.fail_replicate = False
        self.b1_app.state.mock_state.fail_replicate = True

        r1 = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "coalesce_key", "value": "GOOD_1", "consistency": "ASYNC"},
            timeout=3.0,
        )
        self.assertEqual(r1.status_code, 200)
        self.assertTrue(r1.json().get("entry_id"))

        r2 = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "coalesce_key_2", "value": "GOOD_2", "consistency": "ASYNC"},
            timeout=3.0,
        )
        self.assertEqual(r2.status_code, 200)
        v_final = r2.json()["version"]

        time.sleep(0.15)
        self.b1_app.state.mock_state.fail_replicate = False
        r3 = httpx.post(
            f"{self.primary_url}/api/v1/write",
            json={"operation": "PUT", "key": "coalesce_key_3", "value": "GOOD_3", "consistency": "SYNC"},
            timeout=4.0,
        )
        self.assertEqual(r3.status_code, 200)
        self._wait_backups_reach(r3.json()["version"], timeout=4.0)

        b1_k1 = httpx.get(f"http://127.0.0.1:{self.b1_port}/api/v1/read/coalesce_key", timeout=2.0).json()
        b2_k1 = httpx.get(f"http://127.0.0.1:{self.b2_port}/api/v1/read/coalesce_key", timeout=2.0).json()
        self.assertEqual(b1_k1["value"], "GOOD_1")
        self.assertEqual(b2_k1["value"], "GOOD_1")
        self.assertEqual(v_final, target_v + 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
