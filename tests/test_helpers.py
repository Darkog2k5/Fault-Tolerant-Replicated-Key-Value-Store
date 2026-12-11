"""Tiện ích dùng chung cho các bộ kiểm thử FastAPI chạy nền (ServerHandle, cổng trống)."""

from __future__ import annotations

import asyncio
import socket
import sys
import threading
import time
from typing import Any, Optional

import httpx
import uvicorn


def find_free_port() -> int:
    """Tìm một cổng TCP trống trên localhost (127.0.0.1)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class _ThreadUvicornServer(uvicorn.Server):
    """Uvicorn server chạy trong background thread không cài đặt signal handler."""

    def install_signal_handlers(self):
        pass


class ServerHandle:
    """Quản lý vòng đời một ứng dụng FastAPI trên background thread."""

    def __init__(self, app: Any, host: str, port: int):
        self.app = app
        self.host = host
        self.port = port
        self.url = f"http://{host}:{port}"
        self._server: Optional[_ThreadUvicornServer] = None
        self._thread: Optional[threading.Thread] = None

    def start(self, timeout: float = 5.0) -> None:
        config = uvicorn.Config(
            self.app,
            host=self.host,
            port=self.port,
            log_level="warning",
            access_log=False,
        )
        self._server = _ThreadUvicornServer(config)

        def _run():
            if sys.platform == "win32":
                loop = asyncio.SelectorEventLoop()
            else:
                loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            try:
                loop.run_until_complete(self._server.serve())
            finally:
                loop.close()

        self._thread = threading.Thread(target=_run, daemon=True)
        self._thread.start()

        deadline = time.time() + timeout
        while time.time() < deadline:
            if getattr(self._server, "started", False):
                try:
                    r = httpx.get(f"{self.url}/api/v1/health", timeout=0.5, trust_env=False)
                    if r.status_code == 200:
                        return
                except Exception:
                    pass
            time.sleep(0.05)
        raise RuntimeError(f"Server tại {self.url} không khởi động kịp sau {timeout}s")

    def stop(self, timeout: float = 5.0) -> None:
        if self._server is not None:
            self._server.should_exit = True
        if self._thread is not None:
            self._thread.join(timeout=timeout)


def reset_mock_backup_state(mock_app: Any) -> None:
    """Đưa toàn bộ trạng thái Mock Backup (dữ liệu + lỗi tiêm) về sạch như mới khởi động."""
    st = mock_app.state.mock_state
    st.current_version = 0
    st.pending.clear()
    st.storage.clear()
    st.committed_log.clear()
    st.replicate_order.clear()
    st.delay_sec = 0.0
    st.fail_replicate = False
    st.drop_commit = False
    st.is_catching_up = False
    st.fail_read = False
    st.read_delay_sec = 0.0


def reset_primary_module_state(main_mod: Any, wal_file_path: str) -> None:
    """Đưa trạng thái RAM và file WAL của Primary Node về version=0 sạch hoàn toàn."""
    import os

    if os.path.exists(wal_file_path):
        try:
            os.remove(wal_file_path)
        except OSError:
            with open(wal_file_path, "wb") as f:
                f.truncate(0)
    main_mod.current_version = 0
    main_mod.aborted_pending_version = None
    main_mod.storage.clear()
    main_mod.write_log.clear()
