"""
SmartKVClient — Thư viện Client-Side Middleware đúng mô hình Tanenbaum Fig. 3-10.

Cho phép ứng dụng Client nhúng trực tiếp thư viện (không bắt buộc qua HTTP Proxy trung gian)
để có được tính trong suốt phân tán:
- Read-Your-Writes (RYW)
- Monotonic Reads (MR)
- Local Read-Through Cache (có TTL, giới hạn kích thước LRU, hỗ trợ Tombstone,
  và tuyệt đối không giả mạo node_version cho dữ liệu cũ)
- Tự động Failover qua các Backup Replicas và Fallback về Primary khi timeout / 503.
"""

from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

import httpx


class SmartClientError(Exception):
    """Lỗi nền của SmartKVClient."""

    def __init__(self, status_code: int, detail: Any):
        self.status_code = status_code
        self.detail = detail
        super().__init__(str(detail))


class ValidationError(SmartClientError):
    """Lỗi tham số đầu vào (tương ứng HTTP 400)."""

    def __init__(self, detail: Any):
        super().__init__(400, detail)


class ClusterUnavailableError(SmartClientError):
    """Lỗi không thể hoàn tất thao tác do cụm không khả dụng hoặc không đạt tính nhất quán (HTTP 503)."""

    def __init__(self, detail: Any, status_code: int = 503):
        super().__init__(status_code, detail)


@dataclass
class ReadMetadata:
    """Thông tin giám sát cho một lệnh đọc (nguồn dữ liệu, failover, stale rejection, cache hit)."""

    session_id: str
    source: str  # "local_cache", "backup", "primary"
    node: str
    required_version: int
    stale_rejected: bool
    failover_count: int
    cache_hit: bool
    latency_ms: float


def _normalize_url(url: str) -> str:
    return (url or "").strip().rstrip("/")


def encode_key(key: str) -> str:
    """Mã hoá khóa vào URL; đoạn "." / ".." phải mã hoá, nếu không httpx rút gọn thành đường dẫn khác."""
    return "/".join(
        seg.replace(".", "%2E") if seg in (".", "..") else quote(seg, safe="")
        for seg in key.split("/")
    )


def _extract_error_detail(resp: httpx.Response) -> Any:
    try:
        body = resp.json()
        if isinstance(body, dict) and "detail" in body:
            return body["detail"]
        return body
    except Exception:
        return resp.text or f"HTTP {resp.status_code}"


def _write_error(error: Exception, primary_url: str) -> SmartClientError:
    """Phân biệt lệnh ghi chắc chắn chưa tới Primary (400, 503) với lệnh không rõ kết quả (504)."""
    # httpx không mã hoá được NaN/Infinity/surrogate lẻ nên chưa gửi gì đi.
    if isinstance(error, ValueError):
        return ValidationError(f"Key/value không biểu diễn được bằng JSON chuẩn: {error}")
    if isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)):
        return ClusterUnavailableError(
            {
                "status": "WRITE_FAILED",
                "reason": "PRIMARY_UNREACHABLE",
                "message": f"Không thể kết nối tới Primary Node ({primary_url}): {error}",
            }
        )
    # Đã gửi nhưng mất phản hồi: Primary có thể đã commit, client phải đọc lại để xác minh.
    return ClusterUnavailableError(
        {
            "status": "WRITE_OUTCOME_UNKNOWN",
            "reason": "PRIMARY_TIMEOUT",
            "message": f"Mất phản hồi từ Primary sau khi gửi lệnh ghi, kết quả không xác định: {error!r}",
        },
        status_code=504,
    )


def _init_stats() -> Dict[str, int]:
    return {
        "total_writes": 0,
        "successful_writes": 0,
        "failed_writes": 0,
        "total_reads": 0,
        "backup_hits": 0,
        "primary_hits": 0,
        "cache_hits": 0,
        "read_through_cache_hits": 0,
        "fallback_cache_hits": 0,
        "stale_rejections": 0,
        "backup_failovers": 0,
        "primary_fallbacks": 0,
        "failed_reads": 0,
    }


def _validate_write_params(
    operation: str, key: str, value: Any, consistency: Optional[str]
) -> Tuple[str, str]:
    op = (operation or "").upper()
    if op not in ("PUT", "DELETE"):
        raise ValidationError("Operation phải là PUT hoặc DELETE")
    if key == "":
        raise ValidationError("Key không được để trống")
    if op == "PUT" and value is None:
        raise ValidationError("Thao tác PUT bắt buộc phải có value")
    mode = (consistency or "SYNC").upper()
    if mode not in ("SYNC", "ASYNC", "QUORUM"):
        raise ValidationError("Consistency phải là SYNC, ASYNC hoặc QUORUM")
    return op, mode


class SessionState:
    """
    Trạng thái nhất quán hướng Client cho một phiên làm việc:
    - last_written_version: Phiên bản lớn nhất mà phiên này đã ghi thành công.
    - last_read_version: Phiên bản node_version lớn nhất mà phiên này đã quan sát.
    - local_cache: Bộ nhớ đệm LRU có TTL và hỗ trợ Tombstone (DELETE).

    Bất biến quan trọng của Cache:
    - Mỗi mục cache luôn lưu `version` (phiên bản của riêng key) và `node_version`
      (phiên bản toàn cục của cụm tại thời điểm mục cache đó được xác nhận hợp lệ).
    - Khi chỉ có chính phiên này ghi liên tiếp (`version == prev_required_version + 1`),
      không có thao tác ghi ngoài nào xen vào giữa nên các mục cache đang hợp lệ tại
      `prev_required_version` vẫn hợp lệ tại `version`.
    - Ngược lại, nếu có bước nhảy (`version > prev_required_version + 1`), tồn tại ghi
      từ client khác nên các mục cache cũ giữ nguyên `node_version` cũ và sẽ BỊ TỪ CHỐI
      nếu `node_version < required_version` — tuyệt đối không giả mạo `node_version`.
    """

    def __init__(
        self,
        session_id: str = "default",
        cache_ttl: float = 5.0,
        cache_max_size: int = 1000,
        backing_cache: Optional[Dict[str, Dict[str, Any]]] = None,
    ):
        self.session_id: str = session_id
        self.cache_ttl: float = max(0.0, float(cache_ttl))
        self.cache_max_size: int = max(1, int(cache_max_size))
        self.last_written_version: int = 0
        self.last_read_version: int = 0
        # (version, entry_id) mới nhất đã thấy: so số version chỉ đúng khi hai bên chung một lịch sử.
        self._seen_entry: Tuple[int, Optional[str]] = (0, None)
        # OrderedDict để hỗ trợ LRU eviction; đồng bộ nếu có backing_cache chia sẻ
        self._cache: OrderedDict[str, Dict[str, Any]] = OrderedDict()
        self._backing_cache: Optional[Dict[str, Dict[str, Any]]] = backing_cache

    @property
    def local_cache(self) -> Dict[str, Dict[str, Any]]:
        return self._backing_cache if self._backing_cache is not None else self._cache

    @property
    def required_version(self) -> int:
        return max(self.last_written_version, self.last_read_version)

    @property
    def read_params(self) -> Dict[str, Any]:
        """Tham số để node từ chối đọc nếu không giữ đúng bản ghi mà phiên đã thấy."""
        version, entry_id = self._seen_entry
        if entry_id is None or version != self.required_version:
            return {}
        return {"after_version": version, "after_entry_id": entry_id}

    def _sync_backing(self) -> None:
        if self._backing_cache is not None:
            self._backing_cache.clear()
            for k, v in self._cache.items():
                self._backing_cache[k] = dict(v)

    def _prune_expired(self, now: Optional[float] = None) -> None:
        if self.cache_ttl <= 0:
            if self._cache:
                self._cache.clear()
                self._sync_backing()
            return
        ts = time.monotonic() if now is None else now
        expired_keys = [
            k
            for k, entry in self._cache.items()
            if (ts - float(entry.get("cached_at", 0.0))) > self.cache_ttl
        ]
        if expired_keys:
            for k in expired_keys:
                self._cache.pop(k, None)
            self._sync_backing()

    def _put_cache_entry(self, key: str, entry: Dict[str, Any]) -> None:
        self._cache[key] = entry
        self._cache.move_to_end(key)
        while len(self._cache) > self.cache_max_size:
            self._cache.popitem(last=False)
        self._sync_backing()

    def update_on_write(
        self,
        key: str,
        value: Any,
        version: int,
        operation: str,
        entry_id: Optional[str] = None,
        required_at_send: int = 0,
    ) -> None:
        """Cập nhật trạng thái phiên và local_cache (write-through / tombstone) khi ghi thành công."""
        # Primary luôn cấp số lớn hơn mọi version đã commit trước lúc gửi; nhỏ hơn nghĩa là nó đã
        # mất dữ liệu cũ, nên phiên bắt đầu lại theo lịch sử mới.
        if version <= required_at_send <= self.required_version:
            self.reset()
        if version >= self.required_version:
            self._seen_entry = (version, entry_id)
        op = operation.upper()
        is_deleted = op == "DELETE"
        prev_required = self.required_version
        now = time.monotonic()

        self._prune_expired(now)

        if version > self.last_written_version:
            self.last_written_version = version

        # Nếu version tăng liên tiếp đúng +1 so với trạng thái đã biết của phiên (không có client khác xen vào),
        # các mục cache khác còn hạn đang hợp lệ ở prev_required vẫn chắc chắn không thay đổi ở `version`.
        if prev_required > 0 and version == prev_required + 1:
            for existing_key, existing_entry in self._cache.items():
                if existing_key != key and int(existing_entry.get("node_version", 0)) == prev_required:
                    existing_entry["node_version"] = version

        existing = self._cache.get(key)
        if existing is None or version >= int(existing.get("version", 0)):
            self._put_cache_entry(
                key,
                {
                    "value": None if is_deleted else value,
                    "version": version,
                    # Chỉ biết giá trị này đúng tại `version`; phiên có thể đã thấy version cao hơn.
                    "node_version": version,
                    "found": not is_deleted,
                    "deleted": is_deleted,
                    "cached_at": now,
                },
            )
        else:
            self._sync_backing()

    def update_on_read(self, key: str, resp_data: Dict[str, Any]) -> None:
        """Cập nhật last_read_version và đồng bộ local_cache khi đọc hợp lệ từ replica/primary."""
        node_v = int(resp_data.get("node_version", 0))
        key_v = int(resp_data.get("version", 0))
        now = time.monotonic()

        self._prune_expired(now)

        if node_v > self.required_version:
            self._seen_entry = (node_v, resp_data.get("node_entry_id"))
        if node_v > self.last_read_version:
            self.last_read_version = node_v

        # Lưu vào local_cache các key đã tồn tại hoặc đã bị DELETE (Tombstone)
        if key_v > 0:
            is_deleted = bool(resp_data.get("deleted", False))
            existing = self._cache.get(key)
            if existing is None or key_v >= int(existing.get("version", 0)):
                self._put_cache_entry(
                    key,
                    {
                        "value": None if is_deleted else resp_data.get("value"),
                        "version": key_v,
                        "node_version": max(node_v, key_v),
                        "found": bool(resp_data.get("found", not is_deleted)),
                        "deleted": is_deleted,
                        "cached_at": now,
                    },
                )

    def get_valid_cached(
        self, key: str, required_version: Optional[int] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Trả về mục cache chỉ khi:
        1) Còn hạn TTL (`cache_ttl > 0` và `now - cached_at <= cache_ttl`), VÀ
        2) `entry["node_version"] >= required_version` (đảm bảo tuyệt đối RYW & Monotonic Reads,
           không bao giờ giả mạo node_version cho dữ liệu cũ).
        """
        if self.cache_ttl <= 0:
            return None
        req_v = self.required_version if required_version is None else required_version
        now = time.monotonic()
        entry = self._cache.get(key)
        if entry is None:
            return None
        if (now - float(entry.get("cached_at", 0.0))) > self.cache_ttl:
            self._cache.pop(key, None)
            self._sync_backing()
            return None
        entry_node_v = int(entry.get("node_version", 0))
        if entry_node_v < req_v:
            return None

        self._cache.move_to_end(key)
        is_deleted = bool(entry.get("deleted", False))
        return {
            "node_id": "local_cache",
            "key": key,
            "value": None if is_deleted else entry.get("value"),
            "version": int(entry.get("version", 0)),
            "node_version": entry_node_v,
            "found": not is_deleted,
            "deleted": is_deleted,
        }

    def reset(self) -> None:
        self.last_written_version = 0
        self.last_read_version = 0
        self._seen_entry = (0, None)
        self._cache.clear()
        self._sync_backing()

    def to_dict(self) -> Dict[str, Any]:
        self._prune_expired()
        public_cache = {
            k: {
                "value": v.get("value"),
                "version": v.get("version"),
                "node_version": v.get("node_version"),
                "found": v.get("found"),
                "deleted": v.get("deleted"),
            }
            for k, v in self._cache.items()
        }
        return {
            "session_id": self.session_id,
            "last_written_version": self.last_written_version,
            "last_read_version": self.last_read_version,
            "required_version": self.required_version,
            "cache_ttl": self.cache_ttl,
            "cache_max_size": self.cache_max_size,
            "cache_size": len(self._cache),
            "local_cache": public_cache,
        }


# Backup vừa timeout/mất kết nối bị xếp cuối hàng trong khoảng này, để không phải chờ timeout ở mọi lần đọc.
# shortcut: hằng số cố định, đổi sang cấu hình/backoff khi cụm có nhiều Backup hơn.
BACKUP_COOLDOWN = 5.0


class _ReplicaRouting:
    """Chọn thứ tự node để đọc, dùng chung cho bản đồng bộ và bất đồng bộ."""

    primary_url: str
    backup_urls: List[str]
    _rr_index: int
    _down_until: Dict[str, float]

    def _read_targets(self) -> Tuple[List[Tuple[str, str]], List[str]]:
        """Backup khoẻ (Round-Robin) -> Primary -> Backup đang nghỉ. Trả thêm danh sách Backup đang nghỉ."""
        n = len(self.backup_urls)
        ordered = [self.backup_urls[(self._rr_index + i) % n] for i in range(n)]
        self._rr_index = (self._rr_index + 1) % n if n else 0
        now = time.monotonic()
        down = [u for u in ordered if self._down_until.get(u, 0.0) > now]
        targets = [("backup", u) for u in ordered if u not in down]
        targets.append(("primary", self.primary_url))
        targets.extend(("backup", u) for u in down)
        return targets, down

    def _mark_down(self, url: str) -> None:
        self._down_until[url] = time.monotonic() + BACKUP_COOLDOWN


class AsyncSmartKVClient(_ReplicaRouting):
    """
    Thư viện Client-Side Middleware bất đồng bộ (Fig. 3-10).

    Ứng dụng có thể gọi trực tiếp `put()`, `delete()`, `get()` mà không cần biết
    đến danh sách server, replication lag, timeout hay cơ chế failover bên dưới.
    """

    def __init__(
        self,
        primary_url: str,
        backup_urls: Optional[List[str]] = None,
        session_id: str = "default",
        read_timeout: float = 2.0,
        write_timeout: float = 5.0,
        cache_mode: str = "read_through",
        cache_ttl: float = 5.0,
        cache_max_size: int = 1000,
        http_client: Optional[httpx.AsyncClient] = None,
        backing_cache: Optional[Dict[str, Dict[str, Any]]] = None,
    ):
        self.primary_url: str = _normalize_url(primary_url)
        self.backup_urls: List[str] = [
            _normalize_url(u) for u in (backup_urls or []) if _normalize_url(u)
        ]
        self.read_timeout: float = float(read_timeout)
        self.write_timeout: float = float(write_timeout)
        self.cache_mode: str = (
            cache_mode if cache_mode in ("read_through", "fallback") else "read_through"
        )
        self.session: SessionState = SessionState(
            session_id=session_id,
            cache_ttl=cache_ttl,
            cache_max_size=cache_max_size,
            backing_cache=backing_cache,
        )
        self.stats: Dict[str, int] = _init_stats()
        self._rr_index: int = 0
        self._down_until: Dict[str, float] = {}
        self._lock = asyncio.Lock()
        self._http_client: Optional[httpx.AsyncClient] = http_client
        self._owns_client: bool = http_client is None

    async def __aenter__(self) -> "AsyncSmartKVClient":
        await self._get_client()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    async def _get_client(self) -> httpx.AsyncClient:
        if self._http_client is not None and not self._http_client.is_closed:
            return self._http_client
        limits = httpx.Limits(max_connections=100, max_keepalive_connections=20)
        self._http_client = httpx.AsyncClient(limits=limits, trust_env=False)
        self._owns_client = True
        return self._http_client

    async def aclose(self) -> None:
        if self._owns_client and self._http_client is not None and not self._http_client.is_closed:
            await self._http_client.aclose()
        if self._owns_client:
            self._http_client = None

    async def put(
        self,
        key: str,
        value: Any,
        consistency: str = "SYNC",
        quorum_w: Optional[int] = None,
    ) -> Dict[str, Any]:
        return await self.write("PUT", key, value=value, consistency=consistency, quorum_w=quorum_w)

    async def delete(
        self,
        key: str,
        consistency: str = "SYNC",
        quorum_w: Optional[int] = None,
    ) -> Dict[str, Any]:
        return await self.write("DELETE", key, value=None, consistency=consistency, quorum_w=quorum_w)

    async def write(
        self,
        operation: str,
        key: str,
        value: Any = None,
        consistency: str = "SYNC",
        quorum_w: Optional[int] = None,
    ) -> Dict[str, Any]:
        op, mode = _validate_write_params(operation, key, value, consistency)
        payload: Dict[str, Any] = {
            "operation": op,
            "key": key,
            "value": value if op == "PUT" else None,
            "consistency": mode,
        }
        if quorum_w is not None:
            payload["quorum_w"] = quorum_w

        client = await self._get_client()
        self.stats["total_writes"] += 1
        required_at_send = self.session.required_version

        try:
            resp = await client.post(
                f"{self.primary_url}/api/v1/write",
                json=payload,
                timeout=self.write_timeout,
            )
        except Exception as e:
            self.stats["failed_writes"] += 1
            raise _write_error(e, self.primary_url) from e

        if resp.status_code != 200:
            self.stats["failed_writes"] += 1
            raise SmartClientError(resp.status_code, _extract_error_detail(resp))

        data = resp.json()
        written_version = int(data.get("version", 0))

        async with self._lock:
            self.session.update_on_write(
                key=key,
                value=data.get("value"),
                version=written_version,
                operation=op,
                entry_id=data.get("entry_id"),
                required_at_send=required_at_send,
            )
            self.stats["successful_writes"] += 1

        return data

    async def get_with_meta(
        self,
        key: str,
        bypass_cache: bool = False,
        cache_mode_override: Optional[str] = None,
    ) -> Tuple[Dict[str, Any], ReadMetadata]:
        if key == "":
            raise ValidationError("Key không được để trống")

        t0 = time.perf_counter()
        eff_cache_mode = (
            cache_mode_override
            if cache_mode_override in ("read_through", "fallback")
            else self.cache_mode
        )

        async with self._lock:
            required_version = self.session.required_version
            read_params = self.session.read_params
            self.stats["total_reads"] += 1

            # Bước 0: Read-Through Cache (nếu bật và không yêu cầu bypass)
            if eff_cache_mode == "read_through" and not bypass_cache:
                cached = self.session.get_valid_cached(key, required_version)
                if cached is not None:
                    self.stats["cache_hits"] += 1
                    self.stats["read_through_cache_hits"] += 1
                    dt_ms = (time.perf_counter() - t0) * 1000.0
                    meta = ReadMetadata(
                        session_id=self.session.session_id,
                        source="local_cache",
                        node="local_cache",
                        required_version=required_version,
                        stale_rejected=False,
                        failover_count=0,
                        cache_hit=True,
                        latency_ms=dt_ms,
                    )
                    return cached, meta

            targets, resting = self._read_targets()

        encoded_key = encode_key(key)
        client = await self._get_client()
        stale_detected = False
        failover_count = len(resting)

        # Bước 1 & 2: Backup khoẻ theo Round-Robin, rồi Primary, cuối cùng là Backup vừa hỏng
        for source, url in targets:
            if source == "primary":
                self.stats["primary_fallbacks"] += 1
            try:
                resp = await client.get(
                    f"{url}/api/v1/read/{encoded_key}",
                    params=read_params,
                    timeout=self.read_timeout,
                )
                data = resp.json() if resp.status_code == 200 else None
            except Exception as e:
                data = None
                if source == "backup" and isinstance(e, httpx.TransportError):
                    self._mark_down(url)

            if data is None:
                if source == "backup":
                    self.stats["backup_failovers"] += 1
                    if url not in resting:
                        failover_count += 1
                continue
            self._down_until.pop(url, None)

            if int(data.get("node_version", 0)) < required_version:
                stale_detected = True
                self.stats["stale_rejections"] += 1
                continue

            async with self._lock:
                # Phiên bị đặt lại trong lúc chờ thì kết quả này thuộc lịch sử cũ, không ghi nhận.
                if self.session.required_version >= required_version:
                    self.session.update_on_read(key, data)
                self.stats[f"{source}_hits"] += 1

            dt_ms = (time.perf_counter() - t0) * 1000.0
            meta = ReadMetadata(
                session_id=self.session.session_id,
                source=source,
                node=str(data.get("node_id", url)),
                required_version=required_version,
                stale_rejected=stale_detected,
                failover_count=failover_count,
                cache_hit=False,
                latency_ms=dt_ms,
            )
            return data, meta

        # Bước 3: Fallback từ local_cache CHỈ KHI dữ liệu còn hạn TTL VÀ đạt chuẩn node_version >= required_version
        # (Tuyệt đối KHÔNG giả mạo node_version cho dữ liệu cũ!)
        async with self._lock:
            cached = self.session.get_valid_cached(key, required_version)
            if cached is not None:
                if int(cached["node_version"]) > self.session.last_read_version:
                    self.session.last_read_version = int(cached["node_version"])
                self.stats["cache_hits"] += 1
                self.stats["fallback_cache_hits"] += 1

                dt_ms = (time.perf_counter() - t0) * 1000.0
                meta = ReadMetadata(
                    session_id=self.session.session_id,
                    source="local_cache",
                    node="local_cache",
                    required_version=required_version,
                    stale_rejected=stale_detected,
                    failover_count=failover_count,
                    cache_hit=True,
                    latency_ms=dt_ms,
                )
                return cached, meta

            self.stats["failed_reads"] += 1

        raise ClusterUnavailableError(
            {
                "status": "READ_FAILED",
                "key": key,
                "required_version": required_version,
                "message": "Không thể đọc dữ liệu hợp lệ (đạt required_version) từ Backup, Primary hoặc local_cache.",
            },
            status_code=503,
        )

    async def get(
        self,
        key: str,
        bypass_cache: bool = False,
        cache_mode_override: Optional[str] = None,
    ) -> Dict[str, Any]:
        data, _ = await self.get_with_meta(
            key, bypass_cache=bypass_cache, cache_mode_override=cache_mode_override
        )
        return data

    def reset_session(self) -> None:
        self.session.reset()

    def get_stats(self) -> Dict[str, Any]:
        total_r = self.stats["total_reads"]
        stale_r = self.stats["stale_rejections"]
        cache_h = self.stats["cache_hits"]
        return {
            "stats": dict(self.stats),
            "stale_rejection_rate": (stale_r / total_r) if total_r > 0 else 0.0,
            "cache_hit_rate": (cache_h / total_r) if total_r > 0 else 0.0,
        }


class SmartKVClient(_ReplicaRouting):
    """
    Thư viện Client-Side Middleware đồng bộ (Fig. 3-10) cho các ứng dụng Python thông thường.

    Ví dụ sử dụng:
        with SmartKVClient("http://localhost:8000", ["http://localhost:8001", "http://localhost:8002"]) as kv:
            kv.put("user:1", "Nguyen Van A", consistency="ASYNC")
            item = kv.get("user:1")  # Đảm bảo Read-Your-Writes, Monotonic Reads, Cache & Failover
    """

    def __init__(
        self,
        primary_url: str,
        backup_urls: Optional[List[str]] = None,
        session_id: str = "default",
        read_timeout: float = 2.0,
        write_timeout: float = 5.0,
        cache_mode: str = "read_through",
        cache_ttl: float = 5.0,
        cache_max_size: int = 1000,
    ):
        self.primary_url: str = _normalize_url(primary_url)
        self.backup_urls: List[str] = [
            _normalize_url(u) for u in (backup_urls or []) if _normalize_url(u)
        ]
        self.read_timeout: float = float(read_timeout)
        self.write_timeout: float = float(write_timeout)
        self.cache_mode: str = (
            cache_mode if cache_mode in ("read_through", "fallback") else "read_through"
        )
        self.session: SessionState = SessionState(
            session_id=session_id,
            cache_ttl=cache_ttl,
            cache_max_size=cache_max_size,
        )
        self.stats: Dict[str, int] = _init_stats()
        self._rr_index: int = 0
        self._down_until: Dict[str, float] = {}
        self._client = httpx.Client(trust_env=False)

    def __enter__(self) -> "SmartKVClient":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def put(
        self,
        key: str,
        value: Any,
        consistency: str = "SYNC",
        quorum_w: Optional[int] = None,
    ) -> Dict[str, Any]:
        return self.write("PUT", key, value=value, consistency=consistency, quorum_w=quorum_w)

    def delete(
        self,
        key: str,
        consistency: str = "SYNC",
        quorum_w: Optional[int] = None,
    ) -> Dict[str, Any]:
        return self.write("DELETE", key, value=None, consistency=consistency, quorum_w=quorum_w)

    def write(
        self,
        operation: str,
        key: str,
        value: Any = None,
        consistency: str = "SYNC",
        quorum_w: Optional[int] = None,
    ) -> Dict[str, Any]:
        op, mode = _validate_write_params(operation, key, value, consistency)
        payload: Dict[str, Any] = {
            "operation": op,
            "key": key,
            "value": value if op == "PUT" else None,
            "consistency": mode,
        }
        if quorum_w is not None:
            payload["quorum_w"] = quorum_w

        self.stats["total_writes"] += 1
        required_at_send = self.session.required_version
        try:
            resp = self._client.post(
                f"{self.primary_url}/api/v1/write",
                json=payload,
                timeout=self.write_timeout,
            )
        except Exception as e:
            self.stats["failed_writes"] += 1
            raise _write_error(e, self.primary_url) from e

        if resp.status_code != 200:
            self.stats["failed_writes"] += 1
            raise SmartClientError(resp.status_code, _extract_error_detail(resp))

        data = resp.json()
        written_version = int(data.get("version", 0))
        self.session.update_on_write(
            key=key,
            value=data.get("value"),
            version=written_version,
            operation=op,
            entry_id=data.get("entry_id"),
            required_at_send=required_at_send,
        )
        self.stats["successful_writes"] += 1
        return data

    def get_with_meta(
        self,
        key: str,
        bypass_cache: bool = False,
        cache_mode_override: Optional[str] = None,
    ) -> Tuple[Dict[str, Any], ReadMetadata]:
        if key == "":
            raise ValidationError("Key không được để trống")

        t0 = time.perf_counter()
        eff_cache_mode = (
            cache_mode_override
            if cache_mode_override in ("read_through", "fallback")
            else self.cache_mode
        )
        required_version = self.session.required_version
        read_params = self.session.read_params
        self.stats["total_reads"] += 1

        if eff_cache_mode == "read_through" and not bypass_cache:
            cached = self.session.get_valid_cached(key, required_version)
            if cached is not None:
                self.stats["cache_hits"] += 1
                self.stats["read_through_cache_hits"] += 1
                dt_ms = (time.perf_counter() - t0) * 1000.0
                return cached, ReadMetadata(
                    session_id=self.session.session_id,
                    source="local_cache",
                    node="local_cache",
                    required_version=required_version,
                    stale_rejected=False,
                    failover_count=0,
                    cache_hit=True,
                    latency_ms=dt_ms,
                )

        targets, resting = self._read_targets()
        encoded_key = encode_key(key)
        stale_detected = False
        failover_count = len(resting)

        for source, url in targets:
            if source == "primary":
                self.stats["primary_fallbacks"] += 1
            try:
                resp = self._client.get(
                    f"{url}/api/v1/read/{encoded_key}",
                    params=read_params,
                    timeout=self.read_timeout,
                )
                data = resp.json() if resp.status_code == 200 else None
            except Exception as e:
                data = None
                if source == "backup" and isinstance(e, httpx.TransportError):
                    self._mark_down(url)

            if data is None:
                if source == "backup":
                    self.stats["backup_failovers"] += 1
                    if url not in resting:
                        failover_count += 1
                continue
            self._down_until.pop(url, None)

            if int(data.get("node_version", 0)) < required_version:
                stale_detected = True
                self.stats["stale_rejections"] += 1
                continue

            self.session.update_on_read(key, data)
            self.stats[f"{source}_hits"] += 1
            dt_ms = (time.perf_counter() - t0) * 1000.0
            return data, ReadMetadata(
                session_id=self.session.session_id,
                source=source,
                node=str(data.get("node_id", url)),
                required_version=required_version,
                stale_rejected=stale_detected,
                failover_count=failover_count,
                cache_hit=False,
                latency_ms=dt_ms,
            )

        cached = self.session.get_valid_cached(key, required_version)
        if cached is not None:
            if int(cached["node_version"]) > self.session.last_read_version:
                self.session.last_read_version = int(cached["node_version"])
            self.stats["cache_hits"] += 1
            self.stats["fallback_cache_hits"] += 1
            dt_ms = (time.perf_counter() - t0) * 1000.0
            return cached, ReadMetadata(
                session_id=self.session.session_id,
                source="local_cache",
                node="local_cache",
                required_version=required_version,
                stale_rejected=stale_detected,
                failover_count=failover_count,
                cache_hit=True,
                latency_ms=dt_ms,
            )

        self.stats["failed_reads"] += 1
        raise ClusterUnavailableError(
            {
                "status": "READ_FAILED",
                "key": key,
                "required_version": required_version,
                "message": "Không thể đọc dữ liệu hợp lệ (đạt required_version) từ Backup, Primary hoặc local_cache.",
            },
            status_code=503,
        )

    def get(
        self,
        key: str,
        bypass_cache: bool = False,
        cache_mode_override: Optional[str] = None,
    ) -> Dict[str, Any]:
        data, _ = self.get_with_meta(
            key, bypass_cache=bypass_cache, cache_mode_override=cache_mode_override
        )
        return data

    def reset_session(self) -> None:
        self.session.reset()

    def get_stats(self) -> Dict[str, Any]:
        total_r = self.stats["total_reads"]
        stale_r = self.stats["stale_rejections"]
        cache_h = self.stats["cache_hits"]
        return {
            "stats": dict(self.stats),
            "stale_rejection_rate": (stale_r / total_r) if total_r > 0 else 0.0,
            "cache_hit_rate": (cache_h / total_r) if total_r > 0 else 0.0,
        }
