"""FastAPI front-end for the QUIC path-switch drill.

Open /docs and launch a drill with POST /api/drill.  The whole exercise runs
inside this service: a QUIC server (aioquic), two local UDP relay paths
(original A / backup B) and a QUIC client that uploads a sample file.

POST /api/demo/timely-receipt and POST /api/demo/late-receipt are one-click
presets for the two receipt cases (delivered before the upload deadline and
delivered after it).
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field

from .core import DrillBusyError, DrillCore, DrillParams

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)
logger = logging.getLogger("drill.main")

core = DrillCore.from_env()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await core.start()
    logger.info("drill core up; swagger UI at /docs")
    yield
    await core.stop()


app = FastAPI(
    title="采集器上传换路演练 API",
    description=(
        "采集器经 QUIC 上传诊断文件的换路演练：两路本地 UDP 转发（原路 A / 备用路 B），"
        "收到半份文件时探测备用路（可模拟任一方向断流），探测期间原路照传；"
        "备用路送达后续正文并带回回执后、在文件收完前关闭原路；备用路不通则报告失败、"
        "原路传到结束。两种结果都沿用同一 QUIC 连接和同一上传流。\n\n"
        "**上传判定**：客户端必须在总时限（`overall_timeout_s`）内从原上传流收齐回执，"
        "且回执中的字节数与 SHA-256 和客户端发出的文件一致，才会向服务端确认回执；"
        "服务端收到确认后才发布本轮成品。到期仍未确认则 `upload_result=timeout`，"
        "迟到的回执不会触发发布，数据卷中原有文件保持不变。"
        "回执及时且校验通过时，发送节奏或换路收尾不会把上传改判为超时。\n\n"
        "**响应**分别给出 `upload_result`（success / timeout / error）与 "
        "`switch_result`（success / failed / skipped / aborted）。\n\n"
        "**/docs 演示**：`POST /api/demo/timely-receipt`（回执按时到达，成品发布）与 "
        "`POST /api/demo/late-receipt`（回执迟到，不发布成品）。"
    ),
    version="2.0.0",
    lifespan=lifespan,
)


class DrillRequest(BaseModel):
    size: int = Field(
        2_000_000, ge=65_536, le=32_000_000, description="样例文件大小（字节）"
    )
    chunk_size: int = Field(16_000, ge=1_000, le=64_000, description="每次写入的字节数")
    pace_ms: int = Field(20, ge=0, le=1_000, description="每块发送间隔毫秒数（演练节奏）")
    backup_cut: Literal["none", "up", "down"] = Field(
        "none",
        description="备用路断流方向：up=客户端→服务端，down=服务端→客户端，none=不断流",
    )
    probe_timeout_ms: int = Field(
        600, ge=100, le=10_000, description="备用路探测超时（毫秒）"
    )
    settle_ms: int = Field(
        100, ge=0, le=2_000, description="换路后、关原路前的稳定等待（毫秒）"
    )
    seed: int | None = Field(None, description="样例文件内容随机种子（可复现）")
    overall_timeout_s: float = Field(
        30.0,
        ge=1.0,
        le=120.0,
        description="总时限（秒）：从演练开始计，客户端须在此前收齐并校验回执",
    )
    confirm_grace_ms: int = Field(
        1_000,
        ge=0,
        le=10_000,
        description="回执确认往返的额外宽限（毫秒），仅用于让服务端收到客户端确认",
    )
    receipt_delay_ms: int = Field(
        0,
        ge=0,
        le=30_000,
        description=(
            "演示用：服务端收齐文件后延迟多久再发回执（毫秒），用于复现迟到回执；"
            "延迟超过总时限即可演示“回执迟到不发布”"
        ),
    )

    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "summary": "回执按时到达（发布成品）",
                    "value": {
                        "size": 500_000,
                        "seed": 42,
                        "pace_ms": 10,
                        "overall_timeout_s": 10,
                        "receipt_delay_ms": 0,
                    },
                },
                {
                    "summary": "回执迟到（不发布成品，上传超时）",
                    "value": {
                        "size": 500_000,
                        "seed": 42,
                        "pace_ms": 10,
                        "overall_timeout_s": 3,
                        "receipt_delay_ms": 4000,
                    },
                },
                {
                    "summary": "换路成功 + 回执按时到达",
                    "value": {
                        "size": 1_000_000,
                        "seed": 42,
                        "pace_ms": 20,
                        "backup_cut": "none",
                        "overall_timeout_s": 30,
                    },
                },
            ]
        }
    }


@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse("/docs")


@app.get("/api/health")
async def health():
    return {"status": "ok", "docs": "/docs", "drill_endpoint": "POST /api/drill"}


@app.get("/api/paths")
async def paths():
    """两路 UDP 转发的实时状态与计数。"""
    return {
        "quic_server": core.quic_addr,
        "path_a_original": {"relay": core.relay_a_addr, **core.relay_a.stats()},
        "path_b_backup": {"relay": core.relay_b_addr, **core.relay_b.stats()},
        "drill_running": core.lock.locked(),
    }


@app.get("/api/products")
async def products():
    """数据卷中已发布的成品（只列出文件，不删除、不改写）。"""
    items = []
    try:
        names = sorted(os.listdir(core.data_dir))
    except FileNotFoundError:
        names = []
    for name in names:
        path = os.path.join(core.data_dir, name)
        if not os.path.isfile(path):
            continue
        st = os.stat(path)
        items.append({"name": name, "size": st.st_size, "path": path})
    return {"data_dir": core.data_dir, "count": len(items), "products": items}


async def _run(params: DrillParams) -> dict:
    try:
        return await core.run_drill(params)
    except DrillBusyError:
        raise HTTPException(status_code=409, detail="another drill is already running")


@app.post("/api/drill")
async def run_drill(req: DrillRequest):
    """跑一次换路演练。

    返回 `upload_result`（上传是否在总时限内收到并校验回执、成品是否发布）与
    `switch_result`（换路结果）两个独立结果，以及两路实收包数、关原路时已收字节数、
    成品 SHA-256 等证据。
    """
    return await _run(DrillParams(**req.model_dump()))


@app.post(
    "/api/demo/timely-receipt",
    summary="演示：回执按时到达",
    description=(
        "固定参数跑一次小文件上传：回执在总时限内送达原上传流，客户端校验 SHA-256 "
        "后确认，服务端发布本轮成品。响应中 upload_result=success、published=true。"
    ),
)
async def demo_timely_receipt():
    return await _run(
        DrillParams(
            size=500_000,
            seed=42,
            pace_ms=10,
            overall_timeout_s=10.0,
            receipt_delay_ms=0,
        )
    )


@app.post(
    "/api/demo/late-receipt",
    summary="演示：回执迟到",
    description=(
        "服务端收齐文件后延迟 4 秒再发回执，而总时限为 3 秒；客户端在时限内收不到回执，"
        "到期报告 upload_result=timeout，迟到的回执即便校验一致也不发布成品，数据卷中"
        "原有文件保持不变。"
    ),
)
async def demo_late_receipt():
    return await _run(
        DrillParams(
            size=500_000,
            seed=42,
            pace_ms=10,
            overall_timeout_s=3.0,
            receipt_delay_ms=4_000,
        )
    )
