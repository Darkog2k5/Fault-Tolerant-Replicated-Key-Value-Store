"""HTTP API cho Backup Replica Node."""

from contextlib import asynccontextmanager
from typing import Any, Literal

import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from config import (
    CATCHUP_DELAY_MS,
    CATCHUP_HTTP_TIMEOUT,
    DATA_DIR,
    ENABLE_FAULT_INJECTION,
    NODE_ID,
    PORT,
    PRIMARY_FAILURES_BEFORE_DEGRADED,
    PRIMARY_URL,
    PENDING_TTL,
    REPLICATE_CATCHUP_DEADLINE,
    SYNC_INTERVAL,
)
from node import BackupNode


class RequestModel(BaseModel):
    model_config = ConfigDict(extra="ignore")


class ReplicateRequest(RequestModel):
    version: int = Field(ge=1)
    commit_version: int = Field(ge=0)
    operation: Literal["PUT", "DELETE"]
    key: str
    # Primary nhận mọi giá trị JSON (chuỗi, số, bool, object, mảng) nên Backup cũng vậy.
    value: Any = None
    timestamp: float | None = None
    entry_id: str | None = None
    commit_entry_id: str | None = None
    prev_entry_id: str | None = None

    @model_validator(mode="after")
    def require_value_for_put(self):
        if self.operation == "PUT" and self.value is None:
            raise ValueError("PUT yêu cầu value")
        return self


class CommitRequest(RequestModel):
    commit_version: int = Field(ge=0)
    commit_entry_id: str | None = None


class FaultConfigRequest(RequestModel):
    # Trần 60 s: độ trễ quá lớn treo request (và giữ kết nối) gần như vĩnh viễn.
    replicate_delay_ms: int | None = Field(default=None, ge=0, le=60_000)
    read_delay_ms: int | None = Field(default=None, ge=0, le=60_000)
    fail_replicate: bool | None = None
    fail_read: bool | None = None


def create_app(node: BackupNode | None = None) -> FastAPI:
    backup = node or BackupNode(
        node_id=NODE_ID,
        primary_url=PRIMARY_URL,
        data_dir=DATA_DIR,
        catchup_http_timeout=CATCHUP_HTTP_TIMEOUT,
        replicate_catchup_deadline=REPLICATE_CATCHUP_DEADLINE,
        primary_failures_before_degraded=PRIMARY_FAILURES_BEFORE_DEGRADED,
        sync_interval=SYNC_INTERVAL,
        catchup_delay_ms=CATCHUP_DELAY_MS,
        pending_ttl=PENDING_TTL,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await backup.start()
        try:
            yield
        finally:
            await backup.close()

    app = FastAPI(title=f"Backup Node {backup.node_id}", lifespan=lifespan)
    app.state.backup_node = backup

    @app.get("/api/v1/health")
    async def health():
        return await backup.health_state()

    # {key:path} để khóa phân cấp như "users/101/profile" đọc được giống Primary.
    @app.get("/api/v1/read/{key:path}")
    async def read(
        key: str,
        after_version: int = Query(0, ge=0),
        after_entry_id: str | None = None,
    ):
        # Giống Primary và Proxy: khóa rỗng là yêu cầu sai, không phải "không tìm thấy".
        if key == "":
            raise HTTPException(status_code=400, detail="Key không được để trống")
        try:
            return await backup.read(key, after_version, after_entry_id)
        except RuntimeError as error:
            if str(error) in ("NODE_CATCHING_UP", "NODE_DIVERGED"):
                raise HTTPException(status_code=503, detail=str(error)) from error
            if str(error) == "HISTORY_MISMATCH":
                raise HTTPException(status_code=409, detail="HISTORY_MISMATCH") from error
            if str(error) == "FAULT_INJECTED_READ":
                raise HTTPException(status_code=503, detail="FAULT_INJECTED_READ") from error
            raise

    @app.post("/api/v1/replicate")
    async def replicate(request: ReplicateRequest):
        acknowledged, reason, current_version = await backup.replicate(
            request.model_dump(exclude_unset=True)
        )
        if acknowledged:
            return {
                "status": "ACK",
                "node_id": backup.node_id,
                "applied_version": request.version,
            }
        return JSONResponse(
            status_code=503,
            content={
                "status": "NACK",
                "node_id": backup.node_id,
                "reason": reason,
                "current_version": current_version,
            },
        )

    @app.post("/api/v1/commit")
    async def commit(request: CommitRequest):
        await backup.commit(request.commit_version, request.commit_entry_id)
        return {
            "status": "COMMITTED",
            "node_id": backup.node_id,
            "commit_version": request.commit_version,
        }

    @app.get("/api/v1/debug/state")
    async def debug_state():
        return await backup.debug_state()

    @app.post("/api/v1/debug/faults")
    async def configure_faults(request: FaultConfigRequest):
        if not ENABLE_FAULT_INJECTION:
            raise HTTPException(status_code=403, detail="FAULT_INJECTION_DISABLED")
        faults = await backup.set_faults(
            replicate_delay_ms=request.replicate_delay_ms,
            read_delay_ms=request.read_delay_ms,
            fail_replicate=request.fail_replicate,
            fail_read=request.fail_read,
        )
        return {"node_id": backup.node_id, "faults": faults}

    @app.post("/api/v1/debug/catchup")
    async def trigger_catchup():
        ok = await backup.catch_up()
        return {"node_id": backup.node_id, "caught_up": ok, "state": await backup.debug_state()}

    return app


app = create_app()


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT)
