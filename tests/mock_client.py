"""Script kiểm thử nhanh (Smoke Verification) với assert đầy đủ trên cụm đang chạy (Docker/Local)."""

import os
import sys
import time
import httpx

PRIMARY_URL = os.getenv("PRIMARY_URL", "http://localhost:8000").rstrip("/")
PROXY_URL = os.getenv("PROXY_URL", "http://localhost:8080").rstrip("/")


def run_tests():
    client = httpx.Client(trust_env=False)
    try:
        print("=== 1. KIỂM TRA HEALTH CỦA PRIMARY ===")
        h = client.get(f"{PRIMARY_URL}/api/v1/health", timeout=3.0)
        assert h.status_code == 200, f"Primary health lỗi HTTP {h.status_code}"
        h_data = h.json()
        assert h_data["status"] == "ALIVE" and h_data["role"] == "PRIMARY", h_data
        v_start = h_data["current_version"]
        print("OK Health:", h_data)

        print("\n=== 2. TEST GHI 3 CHẾ ĐỘ TRỰC TIẾP TRÊN PRIMARY (SYNC, QUORUM, ASYNC) ===")
        versions = []
        for i, mode in enumerate(["SYNC", "QUORUM", "ASYNC"], 1):
            payload = {
                "operation": "PUT",
                "key": f"smoke_key_{i}",
                "value": f"val_{mode}",
                "consistency": mode,
            }
            t0 = time.perf_counter()
            resp = client.post(f"{PRIMARY_URL}/api/v1/write", json=payload, timeout=5.0)
            dt = (time.perf_counter() - t0) * 1000.0
            assert resp.status_code == 200, f"Write {mode} thất bại: {resp.status_code} {resp.text}"
            body = resp.json()
            assert body["status"] == "SUCCESS" and body.get("entry_id"), body
            assert body["version"] == v_start + i, f"Version không tăng đơn điệu: {body}"
            versions.append(body["version"])
            print(f"OK [{mode}] HTTP 200 ({dt:.1f}ms) -> v={body['version']} acks={body['acks']} entry_id={body['entry_id']}")

        print("\n=== 3. TEST ĐỌC DỮ LIỆU TRÊN PRIMARY ===")
        r = client.get(f"{PRIMARY_URL}/api/v1/read/smoke_key_1", timeout=3.0)
        assert r.status_code == 200
        r_data = r.json()
        assert r_data["found"] is True and r_data["value"] == "val_SYNC", r_data
        print("OK Read smoke_key_1:", r_data)

        print("\n=== 4. TEST XÓA (TOMBSTONE) & ĐỌC LẠI ===")
        del_resp = client.post(
            f"{PRIMARY_URL}/api/v1/write",
            json={"operation": "DELETE", "key": "smoke_key_1", "consistency": "SYNC"},
            timeout=5.0,
        )
        assert del_resp.status_code == 200, del_resp.text
        v_del = del_resp.json()["version"]
        r_after = client.get(f"{PRIMARY_URL}/api/v1/read/smoke_key_1", timeout=3.0).json()
        assert r_after["found"] is False and r_after["deleted"] is True and r_after["version"] == v_del, r_after
        print("OK Tombstone sau khi xóa:", r_after)

        print("\n=== 5. TEST API CATCH-UP (CHO SV2) ===")
        catchup_resp = client.get(
            f"{PRIMARY_URL}/api/v1/catch-up", params={"from_version": v_start}, timeout=3.0
        )
        assert catchup_resp.status_code == 200
        cu_data = catchup_resp.json()
        assert cu_data["missed_count"] >= 4 and len(cu_data["entries"]) == cu_data["missed_count"], cu_data
        assert all(e.get("entry_id") for e in cu_data["entries"]), "Thiếu entry_id trong /catch-up"
        print(f"OK Catch-up từ v={v_start}: missed_count={cu_data['missed_count']}, primary_v={cu_data['current_primary_version']}")

        print("\n=== 6. TEST SMART CLIENT PROXY (CHO SV3) ===")
        try:
            ph = client.get(f"{PROXY_URL}/api/v1/health", timeout=2.0)
        except Exception as e:
            print(f"[!] Bỏ qua test Proxy vì {PROXY_URL} chưa khởi chạy ({e})")
            return

        assert ph.status_code == 200, ph.text
        ph_data = ph.json()
        assert ph_data["status"] == "ALIVE" and ph_data["role"] == "PROXY", ph_data
        print("OK Proxy Health:", ph_data)

        headers = {"X-Session-ID": f"smoke-{int(time.time())}"}
        for mode in ("SYNC", "QUORUM", "ASYNC"):
            key = f"proxy_key_{mode.lower()}"
            val = f"proxy_val_{mode}"
            w_resp = client.post(
                f"{PROXY_URL}/api/v1/write",
                headers=headers,
                json={"operation": "PUT", "key": key, "value": val, "consistency": mode},
                timeout=5.0,
            )
            assert w_resp.status_code == 200, w_resp.text
            print(f"OK [Proxy Write {mode}] -> v={w_resp.json()['version']}")

        for mode in ("SYNC", "QUORUM", "ASYNC"):
            key = f"proxy_key_{mode.lower()}"
            expected = f"proxy_val_{mode}"
            # Đọc qua Read-Through Cache
            r_cache = client.get(f"{PROXY_URL}/api/v1/read/{key}", headers=headers, timeout=3.0)
            assert r_cache.status_code == 200 and r_cache.json()["value"] == expected, r_cache.text
            # Đọc bypass_cache để xác minh cụm replica / RYW
            r_net = client.get(
                f"{PROXY_URL}/api/v1/read/{key}",
                headers=headers,
                params={"bypass_cache": "true"},
                timeout=3.0,
            )
            assert r_net.status_code == 200 and r_net.json()["value"] == expected, r_net.text
            print(
                f"OK [Proxy Read {mode}] cache_src={r_cache.headers.get('X-Proxy-Source')}, "
                f"net_src={r_net.headers.get('X-Proxy-Source')} ({r_net.headers.get('X-Proxy-Node')})"
            )

        sess_resp = client.get(f"{PROXY_URL}/api/v1/session", headers=headers, timeout=2.0)
        assert sess_resp.status_code == 200
        print("OK Proxy Session:", sess_resp.json()["required_version"], "cache_size=", sess_resp.json()["cache_size"])
        print("\n>>> TẤT CẢ KIỂM TRA SMOKE ĐỀU ĐẠT (ALL ASSERTS PASSED)! <<<")
    finally:
        client.close()


if __name__ == "__main__":
    try:
        run_tests()
    except AssertionError as err:
        print(f"\n[FAIL] Smoke test thất bại: {err}", file=sys.stderr)
        sys.exit(1)
