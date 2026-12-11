"""
Demo Dashboard (Cổng 8500) cho Track C: Fault-Tolerant Replicated Key-Value Store.

Đóng vai trò Client Application nhúng trực tiếp thư viện `AsyncSmartKVClient` (SV3 - Fig. 3-10),
cung cấp giao diện web trực quan để giám sát cụm 3 node, tiêm độ trễ/lỗi trên Backup,
và so sánh trực tiếp Raw Read vs Smart Client Read khi bảo vệ đồ án.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

THIS_DIR = Path(__file__).resolve().parent
REPO_ROOT = THIS_DIR.parent


def _load_smart_client():
    candidates = [
        REPO_ROOT / "client_proxy" / "smart_client.py",
        THIS_DIR / "smart_client.py",
    ]
    for path in candidates:
        if path.exists():
            name = "demo_ui_smart_client"
            spec = importlib.util.spec_from_file_location(name, path)
            assert spec is not None and spec.loader is not None
            mod = importlib.util.module_from_spec(spec)
            sys.modules[name] = mod
            spec.loader.exec_module(mod)
            return mod
    raise RuntimeError("Không tìm thấy smart_client.py")


sc = _load_smart_client()
AsyncSmartKVClient = sc.AsyncSmartKVClient
SmartClientError = sc.SmartClientError

PORT = int(os.getenv("PORT", "8500"))
PRIMARY_URL = os.getenv("PRIMARY_URL", "http://localhost:8000").strip().rstrip("/")
BACKUP_URLS = [
    u.strip().rstrip("/")
    for u in os.getenv("BACKUP_URLS", "http://localhost:8001,http://localhost:8002").split(",")
    if u.strip()
]
PROXY_URL = os.getenv("PROXY_URL", "http://localhost:8080").strip().rstrip("/")
CACHE_TTL = float(os.getenv("CACHE_TTL", "5.0"))

smart_kv: Optional[Any] = None
admin_http: Optional[httpx.AsyncClient] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global smart_kv, admin_http
    admin_http = httpx.AsyncClient(trust_env=False, timeout=httpx.Timeout(3.0))
    smart_kv = AsyncSmartKVClient(
        primary_url=PRIMARY_URL,
        backup_urls=BACKUP_URLS,
        session_id="dashboard-smart-client",
        read_timeout=1.0,
        write_timeout=5.0,
        cache_mode="read_through",
        cache_ttl=CACHE_TTL,
        cache_max_size=500,
    )
    try:
        yield
    finally:
        if smart_kv is not None:
            await smart_kv.aclose()
        if admin_http is not None:
            await admin_http.aclose()


app = FastAPI(title="Track C — KV Store Demo Dashboard", version="4.2.0", lifespan=lifespan)


class OpWriteRequest(BaseModel):
    operation: str = "PUT"
    key: str
    value: Optional[Any] = None
    consistency: str = "SYNC"
    quorum_w: Optional[int] = None


class OpReadRequest(BaseModel):
    key: str
    bypass_cache: bool = False
    raw_target: Optional[str] = None  # "backup-1", "backup-2", "primary"


class FaultUpdateRequest(BaseModel):
    node: str  # "backup-1" hoặc "backup-2"
    replicate_delay_ms: Optional[int] = None
    read_delay_ms: Optional[int] = None
    fail_replicate: Optional[bool] = None
    fail_read: Optional[bool] = None


def _backup_url_by_name(name: str) -> str:
    if name == "backup-1" and len(BACKUP_URLS) >= 1:
        return BACKUP_URLS[0]
    if name == "backup-2" and len(BACKUP_URLS) >= 2:
        return BACKUP_URLS[1]
    if name == "primary":
        return PRIMARY_URL
    raise HTTPException(status_code=400, detail=f"Node không hợp lệ: {name}")


async def _fetch_node_snapshot(role: str, label: str, url: str) -> Dict[str, Any]:
    assert admin_http is not None
    try:
        h_resp = await admin_http.get(f"{url}/api/v1/health", timeout=1.2)
        health = h_resp.json() if h_resp.status_code == 200 else {"status": f"HTTP {h_resp.status_code}"}
        debug: Dict[str, Any] = {}
        try:
            d_resp = await admin_http.get(f"{url}/api/v1/debug/state", timeout=1.2)
            if d_resp.status_code == 200:
                debug = d_resp.json()
        except Exception:
            pass
        return {
            "label": label,
            "role": role,
            "url": url,
            "online": h_resp.status_code == 200,
            "health": health,
            "debug": debug,
        }
    except Exception as e:
        return {
            "label": label,
            "role": role,
            "url": url,
            "online": False,
            "health": {"status": "OFFLINE", "current_version": None},
            "debug": {"error": str(e)},
        }


@app.get("/", response_class=HTMLResponse)
async def serve_index():
    return HTMLResponse((THIS_DIR / "index.html").read_text(encoding="utf-8"))


@app.get("/api/dashboard/cluster")
async def cluster_overview():
    """Thu thập trạng thái trực tiếp của Primary, Backup 1, Backup 2, Proxy và SmartKVClient."""
    assert smart_kv is not None
    tasks = [_fetch_node_snapshot("PRIMARY", "primary", PRIMARY_URL)]
    for idx, b_url in enumerate(BACKUP_URLS, start=1):
        tasks.append(_fetch_node_snapshot("BACKUP", f"backup-{idx}", b_url))
    if PROXY_URL:
        tasks.append(_fetch_node_snapshot("PROXY", "proxy", PROXY_URL))

    nodes = await asyncio.gather(*tasks)
    return {
        "timestamp": time.time(),
        "nodes": nodes,
        "smart_client": {
            "session": smart_kv.session.to_dict(),
            "stats": smart_kv.get_stats(),
            "cache_mode": smart_kv.cache_mode,
        },
    }


@app.post("/api/dashboard/write")
async def dashboard_write(req: OpWriteRequest):
    assert smart_kv is not None
    parsed_val = req.value
    if req.operation.upper() == "PUT" and isinstance(req.value, str):
        trimmed = req.value.strip()
        if (trimmed.startswith("{") and trimmed.endswith("}")) or (
            trimmed.startswith("[") and trimmed.endswith("]")
        ):
            try:
                parsed_val = json.loads(trimmed)
            except Exception:
                parsed_val = req.value

    t0 = time.perf_counter()
    try:
        data = await smart_kv.write(
            operation=req.operation,
            key=req.key,
            value=parsed_val,
            consistency=req.consistency,
            quorum_w=req.quorum_w,
        )
        return {
            "ok": True,
            "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "data": data,
            "session": smart_kv.session.to_dict(),
        }
    except SmartClientError as err:
        return {
            "ok": False,
            "status_code": err.status_code,
            "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "error": err.detail,
            "session": smart_kv.session.to_dict(),
        }


@app.post("/api/dashboard/read")
async def dashboard_read(req: OpReadRequest):
    """Đọc qua SmartKVClient và (nếu chọn) đối chiếu song song với Raw Direct Read."""
    assert smart_kv is not None and admin_http is not None
    encoded = sc.encode_key(req.key)

    raw_result: Optional[Dict[str, Any]] = None
    if req.raw_target:
        target_url = _backup_url_by_name(req.raw_target)
        t_raw = time.perf_counter()
        try:
            r = await admin_http.get(f"{target_url}/api/v1/read/{encoded}", timeout=1.5)
            raw_result = {
                "target": req.raw_target,
                "ok": r.status_code == 200,
                "status_code": r.status_code,
                "latency_ms": round((time.perf_counter() - t_raw) * 1000.0, 2),
                "data": r.json() if r.headers.get("content-type", "").startswith("application/json") else r.text,
            }
        except Exception as e:
            raw_result = {
                "target": req.raw_target,
                "ok": False,
                "status_code": 0,
                "latency_ms": round((time.perf_counter() - t_raw) * 1000.0, 2),
                "error": str(e),
            }

    try:
        data, meta = await smart_kv.get_with_meta(req.key, bypass_cache=req.bypass_cache)
        smart_result = {
            "ok": True,
            "data": data,
            "meta": {
                "source": meta.source,
                "node": meta.node,
                "required_version": meta.required_version,
                "stale_rejected": meta.stale_rejected,
                "failover_count": meta.failover_count,
                "cache_hit": meta.cache_hit,
                "latency_ms": round(meta.latency_ms, 2),
            },
        }
    except SmartClientError as err:
        smart_result = {
            "ok": False,
            "status_code": err.status_code,
            "error": err.detail,
        }

    return {
        "smart": smart_result,
        "raw": raw_result,
        "session": smart_kv.session.to_dict(),
        "stats": smart_kv.get_stats(),
    }


@app.post("/api/dashboard/faults")
async def update_backup_faults(req: FaultUpdateRequest):
    assert admin_http is not None
    url = _backup_url_by_name(req.node)
    payload = {
        k: v
        for k, v in {
            "replicate_delay_ms": req.replicate_delay_ms,
            "read_delay_ms": req.read_delay_ms,
            "fail_replicate": req.fail_replicate,
            "fail_read": req.fail_read,
        }.items()
        if v is not None
    }
    try:
        resp = await admin_http.post(f"{url}/api/v1/debug/faults", json=payload, timeout=2.0)
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Không thể cấu hình lỗi cho {req.node}: {e}")


@app.post("/api/dashboard/catchup/{node}")
async def trigger_backup_catchup(node: str):
    assert admin_http is not None
    url = _backup_url_by_name(node)
    try:
        resp = await admin_http.post(f"{url}/api/v1/debug/catchup", timeout=5.0)
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Không thể kích hoạt catch-up cho {node}: {e}")


@app.post("/api/dashboard/session/reset")
async def reset_smart_session():
    assert smart_kv is not None
    smart_kv.reset_session()
    smart_kv.stats = sc._init_stats()
    return {"status": "RESET", "session": smart_kv.session.to_dict()}


async def _inject_fault(url: str, faults: Dict[str, Any]) -> None:
    assert admin_http is not None
    # 403 khi Backup không bật ENABLE_FAULT_INJECTION: phải báo lỗi, không chạy demo giả.
    (await admin_http.post(f"{url}/api/v1/debug/faults", json=faults)).raise_for_status()


async def _clear_faults() -> None:
    """Gỡ mọi lỗi đang tiêm; bỏ qua Backup đang chết (khởi động lại là hết lỗi)."""
    assert admin_http is not None
    clean = {"replicate_delay_ms": 0, "read_delay_ms": 0, "fail_replicate": False, "fail_read": False}
    if smart_kv is not None:
        smart_kv._down_until.clear()  # kịch bản sau bắt đầu với mọi Backup được coi là khoẻ
    for url in BACKUP_URLS:
        try:
            await admin_http.post(f"{url}/api/v1/debug/faults", json=clean)
        except httpx.HTTPError:
            pass


@app.post("/api/dashboard/demo/{scenario}")
async def run_guided_demo(scenario: str):
    """Chạy 1 trong 4 kịch bản demo; kịch bản hỏng giữa chừng không được để lại lỗi tiêm trên Backup."""
    try:
        return await _run_scenario(scenario)
    except SmartClientError as err:
        raise HTTPException(status_code=err.status_code, detail=err.detail) from err
    except (httpx.HTTPError, KeyError) as err:
        raise HTTPException(
            status_code=503,
            detail=f"Demo dừng giữa chừng vì một node không phản hồi đúng (cần đủ 3 node ALIVE): {err!r}",
        ) from err
    finally:
        await _clear_faults()


async def _run_scenario(scenario: str) -> Dict[str, Any]:
    assert smart_kv is not None and admin_http is not None
    if len(BACKUP_URLS) < 2:
        raise HTTPException(status_code=400, detail="Cần tối thiểu 2 Backup để chạy kịch bản demo.")

    b1_url, b2_url = BACKUP_URLS[0], BACKUP_URLS[1]
    steps: List[Dict[str, Any]] = []

    if scenario == "ryw":
        # Demo 1: Read-Your-Writes dưới độ trễ ASYNC
        await _inject_fault(b1_url, {"fail_replicate": True})
        # Dưới REPLICATE_TIMEOUT 2s: hàng đợi ASYNC thoát kịp, lệnh SYNC của demo kế tiếp không bị 503
        await _inject_fault(b2_url, {"replicate_delay_ms": 1500})
        steps.append({"step": "1. Tiêm lag 1500ms trên Backup 2 & tạm chặn replicate Backup 1"})

        key = f"demo_ryw_{int(time.time())}"
        val = f"fresh_{int(time.time()) % 10000}"
        w = await smart_kv.put(key, val, consistency="ASYNC")
        steps.append({"step": f"2. SmartClient ghi ASYNC {key}='{val}'", "version": w["version"]})

        raw_r = (await admin_http.get(f"{b2_url}/api/v1/read/{key}")).json()
        smart_d, smart_m = await smart_kv.get_with_meta(key, bypass_cache=True)
        steps.append(
            {
                "step": "3. So sánh đọc ngay lập tức",
                "raw_backup2": {"found": raw_r["found"], "value": raw_r["value"], "node_version": raw_r["node_version"]},
                "smart_client": {
                    "found": smart_d["found"],
                    "value": smart_d["value"],
                    "node_version": smart_d["node_version"],
                    "source": smart_m.source,
                    "stale_rejected": smart_m.stale_rejected,
                },
            }
        )

        # Khôi phục lại bình thường
        await _inject_fault(b1_url, {"fail_replicate": False})
        await _inject_fault(b2_url, {"replicate_delay_ms": 0})
        await admin_http.post(f"{b1_url}/api/v1/debug/catchup")
        await admin_http.post(f"{b2_url}/api/v1/debug/catchup")
        steps.append({"step": "4. Đã gỡ lag và kích hoạt Catch-Up để cụm hội tụ"})
        return {"scenario": "Read-Your-Writes (RYW) dưới Async Lag", "steps": steps}

    if scenario == "monotonic":
        # Demo 2: Monotonic Reads khi 2 Backup lệch version
        key = f"demo_mr_{int(time.time())}"
        w1 = await smart_kv.put(key, "version_OLD", consistency="SYNC")
        await asyncio.sleep(0.15)
        await _inject_fault(b2_url, {"fail_replicate": True})
        w2 = await smart_kv.put(key, "version_NEW", consistency="ASYNC")
        await asyncio.sleep(0.25)

        reader = AsyncSmartKVClient(
            primary_url=PRIMARY_URL,
            backup_urls=[b1_url, b2_url],
            session_id="demo-mr-reader",
            read_timeout=1.0,
            cache_mode="fallback",
        )
        try:
            d1, m1 = await reader.get_with_meta(key, bypass_cache=True)
            raw_b2 = (await admin_http.get(f"{b2_url}/api/v1/read/{key}")).json()
            d2, m2 = await reader.get_with_meta(key, bypass_cache=True)
            steps.append({"step": f"1. Ghi SYNC '{key}=version_OLD' (v={w1['version']}) rồi đóng băng Backup 2"})
            steps.append({"step": f"2. Ghi ASYNC '{key}=version_NEW' (v={w2['version']}) -> Backup 1 cập nhật, Backup 2 tụt hậu"})
            steps.append(
                {
                    "step": "3. Reader đọc lần 1 (Backup 1) rồi đọc lần 2 (Round-Robin gặp Backup 2 cũ)",
                    "read_1": {"value": d1["value"], "node_version": d1["node_version"], "node": m1.node},
                    "raw_backup2_backward": {"value": raw_b2["value"], "node_version": raw_b2["node_version"]},
                    "smart_read_2": {
                        "value": d2["value"],
                        "node_version": d2["node_version"],
                        "node": m2.node,
                        "stale_rejected": m2.stale_rejected,
                    },
                }
            )
        finally:
            await reader.aclose()
            await _inject_fault(b2_url, {"fail_replicate": False})
            await admin_http.post(f"{b2_url}/api/v1/debug/catchup")
        steps.append({"step": "4. Đã khôi phục Backup 2 & đồng bộ bù"})
        return {"scenario": "Monotonic Reads (Chống đọc lùi thời gian)", "steps": steps}

    if scenario == "cache":
        # Demo 3: Read-Through Local Cache & Invalidation
        key = f"demo_cache_{int(time.time())}"
        await smart_kv.put(key, "cached_v1", consistency="SYNC")
        await asyncio.sleep(0.1)
        d_net, m_net = await smart_kv.get_with_meta(key, bypass_cache=True)
        d_hit, m_hit = await smart_kv.get_with_meta(key, bypass_cache=False)
        await smart_kv.put(key, "cached_v2_updated", consistency="SYNC")
        d_upd, m_upd = await smart_kv.get_with_meta(key, bypass_cache=False)
        steps.append(
            {
                "step": "So sánh độ trễ Network Read vs Local Read-Through Cache + Write-Through Invalidation",
                "network_read": {"source": m_net.source, "node": m_net.node, "latency_ms": round(m_net.latency_ms, 2), "value": d_net["value"]},
                "cache_hit_read": {"source": m_hit.source, "cache_hit": m_hit.cache_hit, "latency_ms": round(m_hit.latency_ms, 3), "value": d_hit["value"]},
                "after_put_invalidation": {"source": m_upd.source, "value": d_upd["value"], "version": d_upd["version"]},
            }
        )
        return {"scenario": "Local Read-Through Cache & Invalidation", "steps": steps}

    if scenario == "failover":
        # Demo 4: Failover & Catch-Up Recovery
        # 1800ms > read_timeout 1.0s của Dashboard: đúng tình huống "server times out" trong đề
        await _inject_fault(b1_url, {"fail_replicate": True, "read_delay_ms": 1800})
        key = f"demo_ha_{int(time.time())}"
        w = await smart_kv.put(key, "survived_b1_failure", consistency="QUORUM", quorum_w=2)
        smart_kv._down_until.clear()
        smart_kv._rr_index = 0  # thử Backup 1 (đang lỗi) trước để lần nào cũng thấy failover
        d_ha, m_ha = await smart_kv.get_with_meta(key, bypass_cache=True)
        b1_before = (await admin_http.get(f"{b1_url}/api/v1/health")).json()

        await _inject_fault(b1_url, {"fail_replicate": False, "read_delay_ms": 0})
        cu = (await admin_http.post(f"{b1_url}/api/v1/debug/catchup")).json()
        b1_after = (await admin_http.get(f"{b1_url}/api/v1/read/{key}")).json()

        steps.append({"step": f"1. Giả lập Backup 1 treo (đọc quá timeout, không nhận bản ghi) -> Ghi QUORUM(W=2) vẫn 200 OK (v={w['version']})"})
        steps.append(
            {
                "step": "2. SmartClient đọc: Backup 1 timeout -> tự động Failover",
                "node": m_ha.node,
                "failover_count": m_ha.failover_count,
                "value": d_ha["value"],
                "b1_version_before_catchup": b1_before["current_version"],
            }
        )
        steps.append(
            {
                "step": "3. Khôi phục Backup 1 -> Catch-Up Recovery đồng bộ đủ dữ liệu",
                "caught_up": cu["caught_up"],
                "b1_version_after": b1_after["node_version"],
                "b1_value_after": b1_after["value"],
            }
        )
        return {"scenario": "Quorum Write + Automatic Failover + Catch-Up Recovery", "steps": steps}

    raise HTTPException(status_code=400, detail=f"Kịch bản demo không hợp lệ: {scenario}")


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT)
