"""Demo Dashboard: kịch bản hỏng giữa chừng không được để lại lỗi tiêm trên Backup."""

import asyncio
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi import HTTPException

APP_PATH = Path(__file__).resolve().parents[1] / "demo_ui" / "app.py"


@pytest.fixture
def dashboard():
    spec = importlib.util.spec_from_file_location("demo_dashboard_app", APP_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.BACKUP_URLS = ["http://b1", "http://b2"]
    module.smart_kv = SimpleNamespace(_down_until={"http://b1": float("inf")})
    return module


def test_failed_demo_clears_faults_left_on_the_live_backup(dashboard):
    faults_on_b1 = {}

    async def handler(request):
        if request.url.host == "b2":
            raise httpx.ConnectError("backup-2 đã chết")
        faults_on_b1.update(json.loads(request.content))
        return httpx.Response(200, json={})

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            dashboard.admin_http = client
            await dashboard.run_guided_demo("ryw")

    with pytest.raises(HTTPException) as error:
        asyncio.run(run())
    assert error.value.status_code == 503
    assert dashboard.smart_kv._down_until == {}
    assert faults_on_b1 == {
        "replicate_delay_ms": 0, "read_delay_ms": 0, "fail_replicate": False, "fail_read": False
    }
