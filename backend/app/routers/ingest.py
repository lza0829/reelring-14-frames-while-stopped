from __future__ import annotations
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field
from app.db import db
from app.services.ring import (
    StoppedFrameRejected,
    list_receipts,
    pending_ledger,
    push_batch,
    push_frame,
    record_rejection_receipt,
)

router = APIRouter(tags=["采集"])


class PushIn(BaseModel):
    camera_id: int


class BatchIn(BaseModel):
    camera_id: int
    frames: int = Field(ge=1, le=64, description="本笔帧数量；整笔一个事务，断在半路则整笔回滚")


@router.post("/采集/送帧")
def push(body: PushIn):
    try:
        with db() as conn:
            return push_frame(conn, body.camera_id)
    except StoppedFrameRejected as e:
        # 服务层在自己的事务里只做了读取（未写任何段/寄存）；
        # 这里另开一笔把『拒绝』凭证落进采集回执账，再把 409 还给采集端。
        with db() as conn:
            record_rejection_receipt(
                conn, body.camera_id, policy=e.policy, detail=e.detail, channel="页面单帧"
            )
        raise HTTPException(status_code=409, detail=e.detail)
    except HTTPException as e:
        # 卡满按既有行为把机位翻成停录（这是原路由就有的副作用，保持不变）
        if e.status_code == 409 and "卡满" in str(e.detail):
            with db() as conn:
                conn.execute("UPDATE cameras SET rec_state='停录' WHERE id=?", (body.camera_id,))
        raise


@router.post("/采集/送批")
def push_a_batch(body: BatchIn):
    # 整笔一个 db() 事务：服务层内任一帧失败 → 上下文回滚，这笔的批次/回执/寄存/段全部不落盘；
    # 链路在请求体送完前被掐断时，FastAPI 连端点都不会进，同样等于回到这笔之前。
    with db() as conn:
        return push_batch(conn, body.camera_id, body.frames)


@router.get("/采集/回执")
def receipts(camera_id: int | None = Query(default=None)):
    with db() as conn:
        return list_receipts(conn, camera_id)


@router.get("/寄存")
def deposit_ledger(camera_id: int = Query(...)):
    with db() as conn:
        return pending_ledger(conn, camera_id)
