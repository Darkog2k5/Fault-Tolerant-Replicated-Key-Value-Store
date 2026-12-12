"""
HTTP Proxy / Sidecar Gateway bọc ngoài thư viện SmartKVClient (SV3).

Ứng dụng Python nên import trực tiếp `SmartKVClient` / `AsyncSmartKVClient` từ
`smart_client.py` (đúng mô hình client-side middleware Fig. 3-10). Service HTTP này
bọc ngoài thư viện để hỗ trợ gọi qua REST / Docker Compose / các ngôn ngữ khác.
"""

import os
import string
import sys
import asyncio
import importlib.util
from collections import OrderedDict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional, List, Dict, Any
from urllib.parse import quote

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Header, Query, Response
from pydantic import BaseModel

_THIS_DIR = Path(__file__).resolve().parent


def _load_local_module(module_name: str, file_name: str, marker_attr: str):
    """Nạp đúng module cục bộ trong client_proxy/ kể cả khi sys.modules đang có module trùng tên."""
    try:
        mod = __import__(module_name)
        if getattr(mod, marker_attr, False):
            return mod
    except ImportError:
        pass
    path = _THIS_DIR / file_name
    spec = importlib.util.spec_from_file_location(f"client_proxy_{module_name}", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


cfg = _load_local_module("config", "config.py", "IS_CLIENT_PROXY_CONFIG")
_sc_name = "client_proxy_smart_client"
_sc_spec = importlib.util.spec_from_file_location(_sc_name, _THIS_DIR / "smart_client.py")
assert _sc_spec is not None and _sc_spec.loader is not None
smart_client_mod = importlib.util.module_from_spec(_sc_spec)
sys.modules[_sc_name] = smart_client_mod
_sc_spec.loader.exec_module(smart_client_mod)

SessionState = smart_client_mod.SessionState
AsyncSmartKVClient = smart_client_mod.AsyncSmartKVClient
SmartKVClient = smart_client_mod.SmartKVClient
SmartClientError = smart_client_mod.SmartClientError
_init_stats = smart_client_mod._init_stats

# =====================================================================
# BIẾN TOÀN CỤC ĐỒNG BỘ VỚI PHIÊN MẶC ĐỊNH ("default")
# =====================================================================
last_written_version: int = 0
last_read_version: int = 0
local_cache: Dict[str, Dict[str, Any]] = {}


def _header_safe(text: str) -> str:
    """HTTP header chỉ nhận ASCII in được; session_id tiếng Việt hay có xuống dòng phải mã hoá."""
    return quote(text, safe=string.punctuation + " ")


class ProxyState:
    """Quản lý cấu hình, kết nối HTTP dùng chung và các phiên SmartKVClient theo cơ chế LRU."""

    def __init__(
        self,
        node_id: str = cfg.NODE_ID,
        primary_url: str = cfg.PRIMARY_URL,
        backup_urls: Optional[List[str]] = None,
        read_timeout: float = cfg.READ_TIMEOUT,
        write_timeout: float = cfg.WRITE_TIMEOUT,
        cache_mode: str = cfg.CACHE_MODE,
        cache_ttl: float = cfg.CACHE_TTL,
        cache_max_size: int = cfg.CACHE_MAX_SIZE,
        max_sessions: int = cfg.MAX_SESSIONS,
        use_global_default_session: bool = False,
    ):
        self.node_id: str = node_id
        self.primary_url: str = cfg.normalize_url(primary_url)
        self.backup_urls: List[str] = (
            list(cfg.BACKUP_URLS)
            if backup_urls is None
            else [cfg.normalize_url(u) for u in backup_urls if cfg.normalize_url(u)]
        )
        self.read_timeout: float = read_timeout
        self.write_timeout: float = write_timeout
        self.cache_mode: str = (
            cache_mode if cache_mode in ("read_through", "fallback") else "read_through"
        )
        self.cache_ttl: float = max(0.0, float(cache_ttl))
        self.cache_max_size: int = max(1, int(cache_max_size))
        self.max_sessions: int = max(1, int(max_sessions))
        self.use_global_default_session: bool = use_global_default_session

        self.sessions: "OrderedDict[str, SessionState]" = OrderedDict()
        default_backing = local_cache if use_global_default_session else None
        self.sessions["default"] = SessionState(
            session_id="default",
            cache_ttl=self.cache_ttl,
            cache_max_size=self.cache_max_size,
            backing_cache=default_backing,
        )

        self._rr_index: int = 0
        self._down_until: Dict[str, float] = {}
        self.lock = asyncio.Lock()
        self.client: Optional[httpx.AsyncClient] = None
        self.stats: Dict[str, int] = _init_stats()

    def sync_from_globals_if_default(self, session: SessionState) -> None:
        if self.use_global_default_session and session.session_id == "default":
            session.last_written_version = last_written_version
            session.last_read_version = last_read_version

    def sync_to_globals_if_default(self, session: SessionState) -> None:
        global last_written_version, last_read_version
        if self.use_global_default_session and session.session_id == "default":
            last_written_version = session.last_written_version
            last_read_version = session.last_read_version

    def peek_session(self, session_id: Optional[str] = None) -> SessionState:
        """Đọc trạng thái phiên không tạo phiên mới (tránh rò rỉ bộ nhớ từ GET /health, /session)."""
        sid = (session_id or "default").strip() or "default"
        session = self.sessions.get(sid)
        if session is None:
            return SessionState(
                session_id=sid,
                cache_ttl=self.cache_ttl,
                cache_max_size=self.cache_max_size,
            )
        self.sync_from_globals_if_default(session)
        return session

    def get_session(self, session_id: Optional[str] = None) -> SessionState:
        """Lấy hoặc tạo phiên với giới hạn LRU `max_sessions`."""
        sid = (session_id or "default").strip() or "default"
        session = self.sessions.get(sid)
        if session is None:
            session = SessionState(
                session_id=sid,
                cache_ttl=self.cache_ttl,
                cache_max_size=self.cache_max_size,
            )
            self.sessions[sid] = session
        self.sessions.move_to_end(sid)
        while len(self.sessions) > self.max_sessions:
            evict_key = next(iter(self.sessions))
            if evict_key == "default" and len(self.sessions) > 1:
                self.sessions.move_to_end("default")
                evict_key = next(iter(self.sessions))
            self.sessions.pop(evict_key, None)
        self.sync_from_globals_if_default(session)
        return session

    def build_client_for_session(
        self, session: SessionState, http_client: httpx.AsyncClient
    ) -> AsyncSmartKVClient:
        """Tạo wrapper AsyncSmartKVClient dùng chung HTTP pool, Round-Robin index, stats và session."""
        kv = AsyncSmartKVClient(
            primary_url=self.primary_url,
            backup_urls=self.backup_urls,
            session_id=session.session_id,
            read_timeout=self.read_timeout,
            write_timeout=self.write_timeout,
            cache_mode=self.cache_mode,
            cache_ttl=self.cache_ttl,
            cache_max_size=self.cache_max_size,
            http_client=http_client,
        )
        kv.session = session
        kv.stats = self.stats
        kv._lock = self.lock
        kv._rr_index = self._rr_index
        kv._down_until = self._down_until
        return kv

    def reset_all(self) -> None:
        global last_written_version, last_read_version
        for s in self.sessions.values():
            s.reset()
        default_s = self.sessions.get("default")
        self.sessions.clear()
        if default_s is not None:
            self.sessions["default"] = default_s
        else:
            self.sessions["default"] = SessionState(
                session_id="default",
                cache_ttl=self.cache_ttl,
                cache_max_size=self.cache_max_size,
                backing_cache=local_cache if self.use_global_default_session else None,
            )
        if self.use_global_default_session:
            last_written_version = 0
            last_read_version = 0
            local_cache.clear()
        self._rr_index = 0
        self._down_until.clear()
        self.stats = _init_stats()


class WriteRequest(BaseModel):
    operation: str                          # "PUT" hoặc "DELETE"
    key: str
    value: Optional[Any] = None             # Hỗ trợ str, số, bool, dict, list
    consistency: Optional[str] = "SYNC"     # "SYNC", "ASYNC", "QUORUM"
    quorum_w: Optional[int] = None          # Tuỳ chọn ghi đè W cho QUORUM


def create_proxy_app(
    node_id: Optional[str] = None,
    primary_url: Optional[str] = None,
    backup_urls: Optional[List[str]] = None,
    read_timeout: Optional[float] = None,
    write_timeout: Optional[float] = None,
    cache_mode: Optional[str] = None,
    cache_ttl: Optional[float] = None,
    cache_max_size: Optional[int] = None,
    max_sessions: Optional[int] = None,
    use_global_default_session: bool = False,
) -> FastAPI:
    """Factory khởi tạo ứng dụng FastAPI bọc quanh thư viện SmartKVClient (SV3)."""
    eff_node_id = node_id if node_id is not None else os.getenv("NODE_ID", cfg.NODE_ID)
    eff_port = int(os.getenv("PORT", str(cfg.PORT)))
    eff_primary = (
        primary_url
        if primary_url is not None
        else os.getenv("PRIMARY_URL", cfg.PRIMARY_URL)
    )
    if backup_urls is None:
        raw_backups = os.getenv("BACKUP_URLS", cfg.BACKUP_URLS_STR)
        eff_backups = cfg.parse_backup_urls(raw_backups, eff_node_id, eff_port)
    else:
        eff_backups = backup_urls

    eff_read_timeout = (
        read_timeout
        if read_timeout is not None
        else float(os.getenv("READ_TIMEOUT", str(cfg.READ_TIMEOUT)))
    )
    eff_write_timeout = (
        write_timeout
        if write_timeout is not None
        else float(os.getenv("WRITE_TIMEOUT", str(cfg.WRITE_TIMEOUT)))
    )
    eff_cache_mode = (
        cache_mode
        if cache_mode is not None
        else os.getenv("CACHE_MODE", cfg.CACHE_MODE)
    )
    eff_cache_ttl = (
        cache_ttl
        if cache_ttl is not None
        else float(os.getenv("CACHE_TTL", str(cfg.CACHE_TTL)))
    )
    eff_cache_max_size = (
        cache_max_size
        if cache_max_size is not None
        else int(os.getenv("CACHE_MAX_SIZE", str(cfg.CACHE_MAX_SIZE)))
    )
    eff_max_sessions = (
        max_sessions
        if max_sessions is not None
        else int(os.getenv("MAX_SESSIONS", str(cfg.MAX_SESSIONS)))
    )

    state = ProxyState(
        node_id=eff_node_id,
        primary_url=eff_primary,
        backup_urls=eff_backups,
        read_timeout=eff_read_timeout,
        write_timeout=eff_write_timeout,
        cache_mode=eff_cache_mode,
        cache_ttl=eff_cache_ttl,
        cache_max_size=eff_cache_max_size,
        max_sessions=eff_max_sessions,
        use_global_default_session=use_global_default_session,
    )

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI):
        limits = httpx.Limits(max_connections=100, max_keepalive_connections=20)
        state.client = httpx.AsyncClient(limits=limits, trust_env=False)
        try:
            yield
        finally:
            if state.client is not None and not state.client.is_closed:
                await state.client.aclose()
            state.client = None

    proxy_app = FastAPI(
        title="Smart Client Proxy",
        version="4.2.0",
        lifespan=lifespan,
    )
    proxy_app.state.proxy_state = state

    async def _get_http_client() -> httpx.AsyncClient:
        if state.client is not None and not state.client.is_closed:
            return state.client
        limits = httpx.Limits(max_connections=100, max_keepalive_connections=20)
        state.client = httpx.AsyncClient(limits=limits, trust_env=False)
        return state.client

    @proxy_app.get("/api/v1/health")
    async def health(
        x_session_id: Optional[str] = Header(default=None, alias="X-Session-ID"),
        session_id: Optional[str] = Query(default=None),
    ):
        eff_sid = session_id or x_session_id or "default"
        async with state.lock:
            session = state.peek_session(eff_sid)
            return {
                "status": "ALIVE",
                "node_id": state.node_id,
                "role": "PROXY",
                "current_version": session.required_version,
                "last_written_version": session.last_written_version,
                "last_read_version": session.last_read_version,
                "cache_mode": state.cache_mode,
                "cache_ttl": state.cache_ttl,
                "active_sessions": len(state.sessions),
                "primary_url": state.primary_url,
                "backups": state.backup_urls,
            }

    @proxy_app.get("/api/v1/session")
    async def get_session_info(
        x_session_id: Optional[str] = Header(default=None, alias="X-Session-ID"),
        session_id: Optional[str] = Query(default=None),
    ):
        """API kiểm tra trạng thái phiên và bộ nhớ đệm cục bộ (không tạo phiên mới)."""
        eff_sid = session_id or x_session_id or "default"
        async with state.lock:
            session = state.peek_session(eff_sid)
            data = session.to_dict()
            data["stats"] = dict(state.stats)
            return data

    @proxy_app.delete("/api/v1/session")
    async def reset_session_info(
        all_sessions: bool = Query(default=False),
        x_session_id: Optional[str] = Header(default=None, alias="X-Session-ID"),
        session_id: Optional[str] = Query(default=None),
    ):
        """API đặt lại trạng thái phiên và thống kê (phục vụ kiểm thử tự động)."""
        async with state.lock:
            if all_sessions:
                state.reset_all()
                return {
                    "status": "RESET_ALL",
                    "session": state.get_session("default").to_dict(),
                }
            eff_sid = session_id or x_session_id or "default"
            session = state.get_session(eff_sid)
            session.reset()
            state.sync_to_globals_if_default(session)
            return {
                "status": "RESET",
                "session": session.to_dict(),
            }

    @proxy_app.get("/api/v1/stats")
    async def get_stats():
        """Trả về số liệu thống kê hoạt động định tuyến, cache, nhất quán và failover của Proxy."""
        total_r = state.stats["total_reads"]
        stale_r = state.stats["stale_rejections"]
        cache_h = state.stats["cache_hits"]
        return {
            "node_id": state.node_id,
            "cache_mode": state.cache_mode,
            "cache_ttl": state.cache_ttl,
            "stats": dict(state.stats),
            "stale_rejection_rate": (stale_r / total_r) if total_r > 0 else 0.0,
            "cache_hit_rate": (cache_h / total_r) if total_r > 0 else 0.0,
        }

    @proxy_app.post("/api/v1/write")
    async def handle_write(
        req: WriteRequest,
        response: Response,
        x_session_id: Optional[str] = Header(default=None, alias="X-Session-ID"),
        session_id: Optional[str] = Query(default=None),
    ):
        eff_sid = session_id or x_session_id or "default"
        http_client = await _get_http_client()
        async with state.lock:
            session = state.get_session(eff_sid)
            kv = state.build_client_for_session(session, http_client)

        try:
            data = await kv.write(
                operation=req.operation,
                key=req.key,
                value=req.value,
                consistency=req.consistency or "SYNC",
                quorum_w=req.quorum_w,
            )
        except SmartClientError as err:
            raise HTTPException(status_code=err.status_code, detail=err.detail) from err

        async with state.lock:
            state.sync_to_globals_if_default(session)

        response.headers["X-Session-ID"] = _header_safe(eff_sid)
        response.headers["X-Written-Version"] = str(int(data.get("version", 0)))
        return data

    @proxy_app.get("/api/v1/read/{key:path}")
    async def handle_read(
        key: str,
        response: Response,
        bypass_cache: bool = Query(default=False),
        cache_mode_param: Optional[str] = Query(default=None, alias="cache_mode"),
        cache_control: Optional[str] = Header(default=None, alias="Cache-Control"),
        x_session_id: Optional[str] = Header(default=None, alias="X-Session-ID"),
        session_id: Optional[str] = Query(default=None),
    ):
        eff_sid = session_id or x_session_id or "default"
        eff_bypass = bypass_cache or (
            cache_control is not None and "no-cache" in cache_control.lower()
        )
        http_client = await _get_http_client()
        async with state.lock:
            session = state.get_session(eff_sid)
            kv = state.build_client_for_session(session, http_client)

        try:
            data, meta = await kv.get_with_meta(
                key,
                bypass_cache=eff_bypass,
                cache_mode_override=cache_mode_param,
            )
        except SmartClientError as err:
            raise HTTPException(status_code=err.status_code, detail=err.detail) from err
        finally:
            async with state.lock:
                state._rr_index = kv._rr_index
                state.sync_to_globals_if_default(session)

        response.headers["X-Session-ID"] = _header_safe(meta.session_id)
        response.headers["X-Proxy-Source"] = meta.source
        response.headers["X-Proxy-Node"] = _header_safe(meta.node)
        response.headers["X-Required-Version"] = str(meta.required_version)
        response.headers["X-Stale-Rejected"] = str(meta.stale_rejected).lower()
        response.headers["X-Failover-Count"] = str(meta.failover_count)
        response.headers["X-Cache-Hit"] = str(meta.cache_hit).lower()
        return data

    return proxy_app


# Khởi tạo app mặc định ở mức module (tương thích uvicorn proxy:app)
app = create_proxy_app(use_global_default_session=True)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=cfg.PORT)
