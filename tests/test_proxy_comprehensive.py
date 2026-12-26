"""Bộ kiểm thử độc lập toàn diện cho Smart Client Library & Proxy (SV3).

Mỗi bài kiểm thử tự khởi tạo dữ liệu sạch từ version=0 (có thể chạy lẻ bất kỳ ca nào
bằng `pytest tests/test_proxy_comprehensive.py -k <tên_test>` hoặc đảo thứ tự tuỳ ý).
"""

import asyncio
import os
import sys
import time
import shutil
import tempfile
import unittest
import importlib.util

import httpx

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(TESTS_DIR)
PRIMARY_DIR = os.path.join(REPO_ROOT, "primary_node")
BACKUP_DIR = os.path.join(REPO_ROOT, "backup_node")
PROXY_DIR = os.path.join(REPO_ROOT, "client_proxy")

for p in (TESTS_DIR, PROXY_DIR, PRIMARY_DIR):
    if p not in sys.path:
        sys.path.insert(0, p)

from mock_backup import create_mock_backup_app
from test_helpers import (
    ServerHandle,
    find_free_port,
    reset_mock_backup_state,
    reset_primary_module_state,
)


def _load_module_from_path(module_name: str, file_path: str):
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


class TestClientProxyComprehensive(unittest.TestCase):
    """Bộ kiểm thử tự động toàn diện (độc lập từng ca) cho Smart Client Proxy & SDK (SV3)."""

    temp_dir: str = ""
    b1_port: int = 0
    b2_port: int = 0
    primary_port: int = 0
    proxy_port: int = 0
    b1_url: str = ""
    b2_url: str = ""
    primary_url: str = ""
    proxy_url: str = ""

    b1_app = None
    b2_app = None
    proxy_app = None
    b1_handle: ServerHandle = None  # type: ignore
    b2_handle: ServerHandle = None  # type: ignore
    primary_handle: ServerHandle = None  # type: ignore
    proxy_handle: ServerHandle = None  # type: ignore

    @classmethod
    def setUpClass(cls):
        cls.temp_dir = tempfile.mkdtemp(prefix="kv_proxy_test_")
        cls.b1_port = find_free_port()
        cls.b2_port = find_free_port()
        cls.primary_port = find_free_port()
        cls.proxy_port = find_free_port()

        cls.b1_url = f"http://127.0.0.1:{cls.b1_port}"
        cls.b2_url = f"http://127.0.0.1:{cls.b2_port}"
        cls.primary_url = f"http://127.0.0.1:{cls.primary_port}"
        cls.proxy_url = f"http://127.0.0.1:{cls.proxy_port}"

        os.environ["NODE_ID"] = "primary"
        os.environ["PORT"] = str(cls.primary_port)
        os.environ["REPLICAS"] = f"{cls.b1_url},{cls.b2_url}"
        os.environ["DEFAULT_QUORUM_W"] = "2"
        os.environ["DATA_DIR"] = cls.temp_dir

        global primary_cfg, main_mod, proxy_mod
        while PRIMARY_DIR in sys.path:
            sys.path.remove(PRIMARY_DIR)
        sys.path.insert(0, PRIMARY_DIR)
        sys.modules.pop("config", None)
        sys.modules.pop("replication", None)
        sys.modules.pop("main", None)
        import config as primary_cfg
        import main as main_mod

        while PROXY_DIR in sys.path:
            sys.path.remove(PROXY_DIR)
        sys.path.insert(0, PROXY_DIR)
        import proxy as proxy_mod

        cls.b1_app = create_mock_backup_app("backup-1", primary_url=cls.primary_url)
        cls.b2_app = create_mock_backup_app("backup-2", primary_url=cls.primary_url)

        cls.b1_handle = ServerHandle(cls.b1_app, "127.0.0.1", cls.b1_port)
        cls.b2_handle = ServerHandle(cls.b2_app, "127.0.0.1", cls.b2_port)
        cls.b1_handle.start()
        cls.b2_handle.start()

        cls.primary_handle = ServerHandle(main_mod.app, "127.0.0.1", cls.primary_port)
        cls.primary_handle.start()

        cls.proxy_app = proxy_mod.create_proxy_app(
            node_id="proxy",
            primary_url=cls.primary_url,
            backup_urls=[cls.b1_url, cls.b2_url],
            read_timeout=0.5,
            write_timeout=4.0,
            cache_mode="read_through",
            cache_ttl=5.0,
            cache_max_size=100,
            max_sessions=50,
            use_global_default_session=True,
        )
        cls.proxy_handle = ServerHandle(cls.proxy_app, "127.0.0.1", cls.proxy_port)
        cls.proxy_handle.start()

    @classmethod
    def tearDownClass(cls):
        for h in (cls.proxy_handle, cls.primary_handle, cls.b1_handle, cls.b2_handle):
            if h is not None:
                h.stop()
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

    def _seed_sync_key(self, key: str, value, headers=None) -> int:
        """Ghi 1 khóa SYNC qua Proxy và đợi cả 2 Backup cùng hội tụ."""
        r = httpx.post(
            f"{self.proxy_url}/api/v1/write",
            headers=headers,
            json={"operation": "PUT", "key": key, "value": value, "consistency": "SYNC"},
            timeout=3.0,
        )
        self.assertEqual(r.status_code, 200, r.text)
        v = r.json()["version"]
        self._wait_backups_reach(v)
        return v

    def setUp(self):
        # Đưa toàn bộ cụm (Primary, 2 Backups, Proxy sessions/stats/URLs) về sạch hoàn toàn
        reset_mock_backup_state(self.b1_app)
        reset_mock_backup_state(self.b2_app)
        reset_primary_module_state(main_mod, primary_cfg.WAL_FILE)
        pstate = self.proxy_app.state.proxy_state
        pstate.primary_url = self.primary_url
        pstate.backup_urls = [self.b1_url, self.b2_url]
        pstate.reset_all()

    def test_01_proxy_health_and_config_normalization(self):
        r = httpx.get(f"{self.proxy_url}/api/v1/health", timeout=2.0)
        self.assertEqual(r.status_code, 200)
        data = r.json()
        self.assertEqual(data["status"], "ALIVE")
        self.assertEqual(data["node_id"], "proxy")
        self.assertEqual(data["role"], "PROXY")
        self.assertEqual(data["primary_url"], self.primary_url)
        self.assertEqual(data["backups"], [self.b1_url, self.b2_url])

        parsed = proxy_mod.cfg.parse_backup_urls(
            " http://backup1:8001/ , http://backup2:8002 , http://backup1:8001 , http://localhost:8080/ ",
            node_id="proxy",
            port=8080,
        )
        self.assertEqual(parsed, ["http://backup1:8001", "http://backup2:8002"])

    def test_02_write_forwarding_session_tracking_and_local_cache(self):
        for idx, mode in enumerate(["SYNC", "QUORUM", "ASYNC"], start=1):
            r = httpx.post(
                f"{self.proxy_url}/api/v1/write",
                json={
                    "operation": "PUT",
                    "key": f"w_key_{idx}",
                    "value": f"val_{mode}",
                    "consistency": mode,
                },
                timeout=3.0,
            )
            self.assertEqual(r.status_code, 200)
            body = r.json()
            self.assertEqual(body["status"], "SUCCESS")
            self.assertEqual(body["version"], idx)

            sess = httpx.get(f"{self.proxy_url}/api/v1/session", timeout=2.0).json()
            self.assertEqual(sess["last_written_version"], idx)
            self.assertEqual(sess["local_cache"][f"w_key_{idx}"]["value"], f"val_{mode}")
            self.assertEqual(sess["local_cache"][f"w_key_{idx}"]["version"], idx)
            self.assertEqual(proxy_mod.last_written_version, idx)
            self.assertEqual(proxy_mod.local_cache[f"w_key_{idx}"]["value"], f"val_{mode}")

        self._wait_backups_reach(3)

    def test_03_load_balancing_round_robin_across_backups(self):
        v = self._seed_sync_key("w_key_1", "val_SYNC")
        served_nodes = []
        for _ in range(4):
            r = httpx.get(
                f"{self.proxy_url}/api/v1/read/w_key_1",
                params={"bypass_cache": "true"},
                timeout=2.0,
            )
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.headers.get("X-Proxy-Source"), "backup")
            data = r.json()
            self.assertEqual(data["value"], "val_SYNC")
            self.assertTrue(data["found"])
            served_nodes.append(data["node_id"])

        self.assertEqual(set(served_nodes), {"backup-1", "backup-2"})
        self.assertEqual(served_nodes.count("backup-1"), 2)
        self.assertEqual(served_nodes.count("backup-2"), 2)

        sess = httpx.get(f"{self.proxy_url}/api/v1/session", timeout=2.0).json()
        self.assertGreaterEqual(sess["last_read_version"], v)

    def test_04_read_your_writes_on_async_replication_lag(self):
        self._seed_sync_key("base_k", "init")
        self.b1_app.state.mock_state.fail_replicate = True
        self.b2_app.state.mock_state.fail_replicate = True

        r_write = httpx.post(
            f"{self.proxy_url}/api/v1/write",
            json={
                "operation": "PUT",
                "key": "ryw_key",
                "value": "fresh_value_v2",
                "consistency": "ASYNC",
            },
            timeout=3.0,
        )
        self.assertEqual(r_write.status_code, 200)
        v_new = r_write.json()["version"]

        self.assertLess(self.b1_app.state.mock_state.current_version, v_new)
        self.assertLess(self.b2_app.state.mock_state.current_version, v_new)

        r_read = httpx.get(
            f"{self.proxy_url}/api/v1/read/ryw_key",
            params={"bypass_cache": "true"},
            timeout=2.0,
        )
        self.assertEqual(r_read.status_code, 200)
        self.assertEqual(r_read.headers.get("X-Proxy-Source"), "primary")
        self.assertEqual(r_read.headers.get("X-Stale-Rejected"), "true")

        read_data = r_read.json()
        self.assertEqual(read_data["node_id"], "primary")
        self.assertEqual(read_data["value"], "fresh_value_v2")
        self.assertEqual(read_data["version"], v_new)
        self.assertGreaterEqual(read_data["node_version"], v_new)

    def test_05_read_your_writes_on_quorum_partial_backup_lag(self):
        self._seed_sync_key("q_base", "0")
        self.b2_app.state.mock_state.fail_replicate = True

        r_q = httpx.post(
            f"{self.proxy_url}/api/v1/write",
            json={
                "operation": "PUT",
                "key": "quorum_ryw",
                "value": "quorum_fresh",
                "consistency": "QUORUM",
                "quorum_w": 2,
            },
            timeout=3.0,
        )
        self.assertEqual(r_q.status_code, 200)
        v_q = r_q.json()["version"]

        deadline = time.time() + 2.0
        while time.time() < deadline and self.b1_app.state.mock_state.current_version < v_q:
            time.sleep(0.03)
        self.assertEqual(self.b1_app.state.mock_state.current_version, v_q)
        self.assertLess(self.b2_app.state.mock_state.current_version, v_q)

        for _ in range(2):
            r = httpx.get(
                f"{self.proxy_url}/api/v1/read/quorum_ryw",
                params={"bypass_cache": "true"},
                timeout=2.0,
            )
            self.assertEqual(r.status_code, 200)
            d = r.json()
            self.assertEqual(d["value"], "quorum_fresh")
            self.assertEqual(d["node_id"], "backup-1")
            self.assertGreaterEqual(d["node_version"], v_q)

    def test_06_monotonic_reads_consistency_for_reader_session(self):
        # Tự tạo 2 version liên tiếp để observed_v > 1
        self._seed_sync_key("mr_key", "v1", headers={"X-Session-ID": "writer"})
        self._seed_sync_key("mr_key", "v2", headers={"X-Session-ID": "writer"})

        headers = {"X-Session-ID": "reader-only"}
        r1 = httpx.get(
            f"{self.proxy_url}/api/v1/read/mr_key",
            headers=headers,
            params={"bypass_cache": "true"},
            timeout=2.0,
        )
        self.assertEqual(r1.status_code, 200)
        observed_v = r1.json()["node_version"]
        self.assertGreater(observed_v, 1)

        sess = httpx.get(f"{self.proxy_url}/api/v1/session", headers=headers, timeout=2.0).json()
        self.assertEqual(sess["last_written_version"], 0)
        self.assertEqual(sess["last_read_version"], observed_v)

        self.b2_app.state.mock_state.current_version = 1
        for _ in range(2):
            r2 = httpx.get(
                f"{self.proxy_url}/api/v1/read/mr_key",
                headers=headers,
                params={"bypass_cache": "true"},
                timeout=2.0,
            )
            self.assertEqual(r2.status_code, 200)
            d2 = r2.json()
            self.assertGreaterEqual(d2["node_version"], observed_v)
            self.assertNotEqual(d2["node_id"], "backup-2")

    def test_07_failover_on_backup_503_catching_up_and_both_backups_down(self):
        self._seed_sync_key("fo_key", "val_SYNC")
        self.b1_app.state.mock_state.is_catching_up = True

        for _ in range(2):
            r = httpx.get(
                f"{self.proxy_url}/api/v1/read/fo_key",
                params={"bypass_cache": "true"},
                timeout=2.0,
            )
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.json()["node_id"], "backup-2")

        self.b2_app.state.mock_state.fail_read = True
        r_prim = httpx.get(
            f"{self.proxy_url}/api/v1/read/fo_key",
            params={"bypass_cache": "true"},
            timeout=2.0,
        )
        self.assertEqual(r_prim.status_code, 200)
        self.assertEqual(r_prim.headers.get("X-Proxy-Source"), "primary")
        self.assertEqual(r_prim.json()["node_id"], "primary")
        self.assertEqual(r_prim.json()["value"], "val_SYNC")

    def test_08_failover_on_backup_read_timeout(self):
        self._seed_sync_key("to_key", "val_QUORUM")
        self.b1_app.state.mock_state.read_delay_sec = 1.2  # > read_timeout (0.5s)

        for _ in range(2):
            r = httpx.get(
                f"{self.proxy_url}/api/v1/read/to_key",
                params={"bypass_cache": "true"},
                timeout=3.0,
            )
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.json()["node_id"], "backup-2")
            self.assertEqual(r.json()["value"], "val_QUORUM")

    def test_09_local_cache_fallback_and_tombstone_in_cache(self):
        self._seed_sync_key("w_key_3", "will_be_deleted")
        r_put = httpx.post(
            f"{self.proxy_url}/api/v1/write",
            json={"operation": "PUT", "key": "cached_alive", "value": "from_cache_val", "consistency": "SYNC"},
            timeout=3.0,
        )
        self.assertEqual(r_put.status_code, 200)

        r_del = httpx.post(
            f"{self.proxy_url}/api/v1/write",
            json={"operation": "DELETE", "key": "w_key_3", "consistency": "SYNC"},
            timeout=3.0,
        )
        self.assertEqual(r_del.status_code, 200)
        v_del = r_del.json()["version"]

        self.b1_app.state.mock_state.fail_read = True
        self.b2_app.state.mock_state.fail_read = True
        self.proxy_app.state.proxy_state.primary_url = "http://127.0.0.1:9"

        r_c1 = httpx.get(
            f"{self.proxy_url}/api/v1/read/cached_alive",
            params={"bypass_cache": "true"},
            timeout=2.0,
        )
        self.assertEqual(r_c1.status_code, 200)
        self.assertEqual(r_c1.headers.get("X-Proxy-Source"), "local_cache")
        d_c1 = r_c1.json()
        self.assertEqual(d_c1["node_id"], "local_cache")
        self.assertEqual(d_c1["value"], "from_cache_val")
        self.assertTrue(d_c1["found"])
        self.assertFalse(d_c1["deleted"])

        r_c2 = httpx.get(
            f"{self.proxy_url}/api/v1/read/w_key_3",
            params={"bypass_cache": "true"},
            timeout=2.0,
        )
        self.assertEqual(r_c2.status_code, 200)
        d_c2 = r_c2.json()
        self.assertEqual(d_c2["node_id"], "local_cache")
        self.assertIsNone(d_c2["value"])
        self.assertEqual(d_c2["version"], v_del)
        self.assertFalse(d_c2["found"])
        self.assertTrue(d_c2["deleted"])

        r_miss = httpx.get(
            f"{self.proxy_url}/api/v1/read/unknown_key_xyz",
            params={"bypass_cache": "true"},
            timeout=2.0,
        )
        self.assertEqual(r_miss.status_code, 503)

    def test_10_hierarchical_keys_and_complex_json_via_proxy(self):
        payload_val = {"full_name": "Trần Thị Bích", "roles": ["admin", "user"], "score": 99.5}
        self._seed_sync_key("orgs/ptit/users/101", payload_val)

        r_r = httpx.get(
            f"{self.proxy_url}/api/v1/read/orgs/ptit/users/101",
            params={"bypass_cache": "true"},
            timeout=2.0,
        )
        self.assertEqual(r_r.status_code, 200)
        d_r = r_r.json()
        self.assertEqual(d_r["key"], "orgs/ptit/users/101")
        self.assertEqual(d_r["value"], payload_val)
        self.assertTrue(d_r["found"])

    def test_11_failed_writes_400_and_503_do_not_update_session(self):
        sess_before = httpx.get(f"{self.proxy_url}/api/v1/session", timeout=2.0).json()
        w_before = sess_before["last_written_version"]

        bad_reqs = [
            {"operation": "PATCH", "key": "a", "value": "1"},
            {"operation": "PUT", "key": ""},
            {"operation": "PUT", "key": "a"},
            {"operation": "PUT", "key": "a", "value": "1", "consistency": "INVALID"},
        ]
        for b in bad_reqs:
            resp = httpx.post(f"{self.proxy_url}/api/v1/write", json=b, timeout=2.0)
            self.assertEqual(resp.status_code, 400)

        r_empty_read = httpx.get(f"{self.proxy_url}/api/v1/read/", timeout=2.0)
        self.assertEqual(r_empty_read.status_code, 400)

        self.b2_app.state.mock_state.fail_replicate = True
        r_503 = httpx.post(
            f"{self.proxy_url}/api/v1/write",
            json={"operation": "PUT", "key": "aborted_k", "value": "never_saved", "consistency": "SYNC"},
            timeout=3.0,
        )
        self.assertEqual(r_503.status_code, 503)

        sess_after = httpx.get(f"{self.proxy_url}/api/v1/session", timeout=2.0).json()
        self.assertEqual(sess_after["last_written_version"], w_before)
        self.assertNotIn("aborted_k", sess_after["local_cache"])

    def test_12_multi_session_isolation_and_stats(self):
        h_a = {"X-Session-ID": "session-A"}
        h_b = {"X-Session-ID": "session-B"}

        v_a = self._seed_sync_key("isolated_k", "val_A", headers=h_a)

        # Tạo 1 stale rejection thật trong chính bài test này để xác minh stats độc lập
        self.b1_app.state.mock_state.current_version = 0
        r_read = httpx.get(
            f"{self.proxy_url}/api/v1/read/isolated_k",
            headers=h_a,
            params={"bypass_cache": "true"},
            timeout=2.0,
        )
        self.assertEqual(r_read.status_code, 200)

        sa = httpx.get(f"{self.proxy_url}/api/v1/session", headers=h_a, timeout=2.0).json()
        sb = httpx.get(f"{self.proxy_url}/api/v1/session", headers=h_b, timeout=2.0).json()

        self.assertEqual(sa["last_written_version"], v_a)
        self.assertIn("isolated_k", sa["local_cache"])
        self.assertEqual(sb["last_written_version"], 0)
        self.assertNotIn("isolated_k", sb["local_cache"])

        stats_resp = httpx.get(f"{self.proxy_url}/api/v1/stats", timeout=2.0)
        self.assertEqual(stats_resp.status_code, 200)
        stats_data = stats_resp.json()["stats"]
        self.assertGreater(stats_data["total_writes"], 0)
        self.assertGreater(stats_data["total_reads"], 0)
        self.assertGreater(stats_data["stale_rejections"], 0)

    def test_13_e2e_integration_with_real_sv2_backup_node(self):
        # Tự ghi dữ liệu trước khi khởi động BackupNode thật của SV2 (độc lập 100%)
        self._seed_sync_key("isolated_k", "val_A", headers={"X-Session-ID": "seeder"})

        backup_node_mod = _load_module_from_path(
            "sv2_backup_node", os.path.join(BACKUP_DIR, "node.py")
        )
        while BACKUP_DIR in sys.path:
            sys.path.remove(BACKUP_DIR)
        sys.path.insert(0, BACKUP_DIR)
        sys.modules["node"] = backup_node_mod
        sys.modules["config"] = _load_module_from_path(
            "sv2_backup_config", os.path.join(BACKUP_DIR, "config.py")
        )
        backup_main_mod = _load_module_from_path(
            "sv2_backup_main", os.path.join(BACKUP_DIR, "main.py")
        )

        real_b_dir = os.path.join(self.temp_dir, f"real_backup_sv2_{int(time.time() * 1000)}")
        real_b_port = find_free_port()
        real_b_url = f"http://127.0.0.1:{real_b_port}"

        real_node = backup_node_mod.BackupNode(
            node_id="real-backup-sv2",
            primary_url=self.primary_url,
            data_dir=real_b_dir,
            # Test tự bật/tắt is_catching_up/degraded; anti-entropy chạy giữa chừng sẽ ghi đè cờ
            sync_interval=60.0,
        )
        real_b_app = backup_main_mod.create_app(real_node)
        real_b_handle = ServerHandle(real_b_app, "127.0.0.1", real_b_port)
        real_b_handle.start()

        try:
            primary_v = httpx.get(f"{self.primary_url}/api/v1/health", timeout=2.0).json()[
                "current_version"
            ]
            deadline = time.time() + 5.0
            while time.time() < deadline:
                bh = httpx.get(f"{real_b_url}/api/v1/health", timeout=1.0).json()
                if bh["status"] == "ALIVE" and bh["current_version"] >= primary_v:
                    break
                time.sleep(0.05)
            else:
                self.fail(f"Backup SV2 chưa catch-up: health={bh}, last_catchup={real_node.last_catchup}")

            self.proxy_app.state.proxy_state.backup_urls = [real_b_url]
            headers = {"X-Session-ID": "sv2-e2e-session"}
            r1 = httpx.get(
                f"{self.proxy_url}/api/v1/read/isolated_k",
                headers=headers,
                params={"bypass_cache": "true"},
                timeout=2.0,
            )
            self.assertEqual(r1.status_code, 200)
            self.assertEqual(r1.headers.get("X-Proxy-Source"), "backup")
            self.assertEqual(r1.json()["node_id"], "real-backup-sv2")
            self.assertEqual(r1.json()["value"], "val_A")

            real_node.degraded = True
            r_deg = httpx.get(
                f"{self.proxy_url}/api/v1/read/isolated_k",
                headers=headers,
                params={"bypass_cache": "true"},
                timeout=2.0,
            )
            self.assertEqual(r_deg.status_code, 200)
            self.assertEqual(r_deg.headers.get("X-Proxy-Source"), "backup")
            self.assertEqual(r_deg.json()["node_id"], "real-backup-sv2")
            real_node.degraded = False

            real_node.is_catching_up = True
            r_catch = httpx.get(
                f"{self.proxy_url}/api/v1/read/isolated_k",
                headers=headers,
                params={"bypass_cache": "true"},
                timeout=2.0,
            )
            self.assertEqual(r_catch.status_code, 200)
            self.assertEqual(r_catch.headers.get("X-Proxy-Source"), "primary")
            self.assertEqual(r_catch.json()["node_id"], "primary")
            real_node.is_catching_up = False
        finally:
            real_b_handle.stop()

    def test_14_read_through_cache_ttl_lru_and_no_stale_fabrication(self):
        SmartKVClient = proxy_mod.SmartKVClient
        ClusterUnavailableError = proxy_mod.smart_client_mod.ClusterUnavailableError

        with SmartKVClient(
            primary_url=self.primary_url,
            backup_urls=[self.b1_url, self.b2_url],
            session_id="sdk-cache-test",
            read_timeout=0.5,
            cache_mode="read_through",
            cache_ttl=0.4,
            cache_max_size=2,
        ) as kv:
            w1 = kv.put("rt_k1", "v1", consistency="SYNC")
            self._wait_backups_reach(w1["version"])

            d1, m1 = kv.get_with_meta("rt_k1")
            self.assertEqual(m1.source, "local_cache")
            self.assertTrue(m1.cache_hit)
            self.assertEqual(d1["value"], "v1")

            w2 = kv.put("rt_k1", "v2", consistency="SYNC")
            self._wait_backups_reach(w2["version"])
            d2, m2 = kv.get_with_meta("rt_k1")
            self.assertEqual(m2.source, "local_cache")
            self.assertEqual(d2["value"], "v2")

            kv.put("rt_k2", "val2", consistency="SYNC")
            kv.put("rt_k3", "val3", consistency="SYNC")
            self.assertLessEqual(len(kv.session._cache), 2)
            self.assertNotIn("rt_k1", kv.session._cache)

            time.sleep(0.45)
            d3, m3 = kv.get_with_meta("rt_k3")
            self.assertEqual(m3.source, "backup")
            self.assertFalse(m3.cache_hit)
            self.assertEqual(d3["value"], "val3")

        with SmartKVClient(
            primary_url=self.primary_url,
            backup_urls=[self.b1_url, self.b2_url],
            session_id="sdk-no-fabrication",
            read_timeout=0.5,
            cache_mode="read_through",
            cache_ttl=10.0,
        ) as kv_victim:
            w_old = kv_victim.put("stale_guard_key", "OLD_VALUE", consistency="SYNC")
            self._wait_backups_reach(w_old["version"])
            v_old = w_old["version"]

            r_foreign = httpx.post(
                f"{self.primary_url}/api/v1/write",
                json={
                    "operation": "PUT",
                    "key": "stale_guard_key",
                    "value": "NEW_VALUE_BY_OTHER",
                    "consistency": "SYNC",
                },
                timeout=3.0,
            )
            self.assertEqual(r_foreign.status_code, 200)
            self._wait_backups_reach(r_foreign.json()["version"])

            w_other = kv_victim.put("other_key", "other", consistency="SYNC")
            self._wait_backups_reach(w_other["version"])
            self.assertGreater(w_other["version"], v_old + 1)

            self.b1_app.state.mock_state.fail_read = True
            self.b2_app.state.mock_state.fail_read = True
            kv_victim.primary_url = "http://127.0.0.1:9"

            with self.assertRaises(ClusterUnavailableError):
                kv_victim.get("stale_guard_key")

    def test_15_health_and_session_peek_do_not_leak_sessions(self):
        before_count = len(self.proxy_app.state.proxy_state.sessions)
        for i in range(10):
            r = httpx.get(
                f"{self.proxy_url}/api/v1/health",
                headers={"X-Session-ID": f"probe-ghost-{i}"},
                timeout=2.0,
            )
            self.assertEqual(r.status_code, 200)
            s = httpx.get(
                f"{self.proxy_url}/api/v1/session",
                headers={"X-Session-ID": f"probe-ghost-{i}"},
                timeout=2.0,
            )
            self.assertEqual(s.status_code, 200)
        after_count = len(self.proxy_app.state.proxy_state.sessions)
        self.assertEqual(before_count, after_count)

    def test_17_late_write_response_does_not_fabricate_node_version(self):
        """Phản hồi ghi (v5) về sau khi phiên đã thấy v7: v6 của client khác có thể đã đè khóa này."""
        session = proxy_mod.SessionState("late-write")
        session.update_on_read("other", {"node_version": 7, "version": 3, "value": "x", "found": True})
        session.update_on_write("k", "A", 5, "PUT")
        self.assertIsNone(session.get_valid_cached("k"))
        session.update_on_write("k", "B", 8, "PUT")
        self.assertEqual(session.get_valid_cached("k")["value"], "B")

    def test_16_write_timeout_is_504_unknown_and_unreachable_is_503(self):
        state = self.proxy_app.state.proxy_state
        headers = {"X-Session-ID": "timeout-session"}
        orig_timeout = state.write_timeout
        for app in (self.b1_app, self.b2_app):
            app.state.mock_state.delay_sec = 1.0
        state.write_timeout = 0.2
        try:
            r = httpx.post(
                f"{self.proxy_url}/api/v1/write",
                headers=headers,
                json={"operation": "PUT", "key": "slow_k", "value": 1, "consistency": "SYNC"},
                timeout=3.0,
            )
            self.assertEqual(r.status_code, 504)
            self.assertEqual(r.json()["detail"]["status"], "WRITE_OUTCOME_UNKNOWN")
        finally:
            state.write_timeout = orig_timeout
            time.sleep(1.5)  # chờ Primary xử lý xong lệnh ghi đang treo
        sess = httpx.get(f"{self.proxy_url}/api/v1/session", headers=headers, timeout=2.0).json()
        self.assertEqual(sess["last_written_version"], 0)

        dead_url = f"http://127.0.0.1:{find_free_port()}"
        state.primary_url = dead_url
        r = httpx.post(
            f"{self.proxy_url}/api/v1/write",
            headers=headers,
            json={"operation": "PUT", "key": "k", "value": 1, "consistency": "SYNC"},
            timeout=5.0,
        )
        self.assertEqual(r.status_code, 503)
        self.assertEqual(r.json()["detail"]["reason"], "PRIMARY_UNREACHABLE")

        # Bản đồng bộ của thư viện dùng chung cách phân loại lỗi.
        with proxy_mod.SmartKVClient(dead_url, []) as kv:
            with self.assertRaises(proxy_mod.SmartClientError) as ctx:
                kv.put("k", 1)
            self.assertEqual(ctx.exception.status_code, 503)
            # NaN không mã hoá được bằng JSON nên chưa gửi đi: lỗi đầu vào, không phải "không rõ kết quả".
            with self.assertRaises(proxy_mod.SmartClientError) as ctx:
                kv.put("k", float("nan"))
            self.assertEqual(ctx.exception.status_code, 400)
        r = httpx.post(
            f"{self.proxy_url}/api/v1/write",
            content='{"operation": "PUT", "key": "k", "value": NaN}',
            headers={**headers, "Content-Type": "application/json"},
            timeout=5.0,
        )
        self.assertEqual(r.status_code, 400)

    def test_18_dead_backup_costs_one_timeout_then_rests(self):
        """Backup timeout chỉ làm chậm một lần đọc; các lần sau bỏ qua nó, và vẫn dùng nó khi hết cách."""
        calls = []
        alive = {"b2": True, "p": True}

        def handler(request):
            host = request.url.host
            calls.append(host)
            if host == "b1" or not alive[host]:
                raise httpx.ReadTimeout("treo", request=request)
            return httpx.Response(200, json={"node_id": host, "value": 1, "version": 1, "node_version": 1, "found": True})

        with proxy_mod.SmartKVClient("http://p", ["http://b1", "http://b2"]) as kv:
            kv._client = httpx.Client(transport=httpx.MockTransport(handler))
            for _ in range(6):
                data, meta = kv.get_with_meta("k", bypass_cache=True)
                self.assertEqual((data["node_id"], meta.failover_count), ("b2", 1))
            self.assertEqual(calls.count("b1"), 1)

            alive.update(b2=False, p=False)
            kv.session.reset()
            calls.clear()
            with self.assertRaises(proxy_mod.SmartClientError):
                kv.get("k", bypass_cache=True)
            self.assertEqual(calls, ["b2", "p", "b1"])

        async def run():
            calls.clear()
            alive.update(b2=True, p=True)
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
                kv = proxy_mod.AsyncSmartKVClient("http://p", ["http://b1", "http://b2"], http_client=http)
                for _ in range(6):
                    _, meta = await kv.get_with_meta("k", bypass_cache=True)
                    self.assertEqual((meta.node, meta.failover_count), ("b2", 1))
                self.assertEqual(calls.count("b1"), 1)
                kv._down_until["http://b1"] = 0.0  # hết thời gian nghỉ thì thử lại
                await kv.get_with_meta("k", bypass_cache=True)
                await kv.get_with_meta("k", bypass_cache=True)
                self.assertEqual(calls.count("b1"), 2)

        asyncio.run(run())

    def test_19_dot_segment_key_and_non_ascii_session(self):
        """Khóa chứa ".." không được đọc sang API khác; session_id tiếng Việt không được gây lỗi 500."""
        r = httpx.get(f"{self.proxy_url}/api/v1/read/..%2Fhealth", timeout=5.0)
        self.assertEqual((r.status_code, r.json()["key"]), (200, "../health"))
        for sid in ("tr%E1%BA%A7n", "a%0Ab"):
            r = httpx.get(f"{self.proxy_url}/api/v1/read/x?session_id={sid}", timeout=5.0)
            self.assertEqual((r.status_code, r.headers["X-Session-ID"]), (200, sid))


if __name__ == "__main__":
    unittest.main(verbosity=2)
