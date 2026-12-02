from __future__ import annotations
from fastapi import HTTPException
from app.config import STOPPED_POLICIES, STOPPED_POLICY
from app.services.common import now_iso, row_dict


class StoppedFrameRejected(Exception):
    """停录状态下按『丢弃』去向拒绝一帧；路由层据此补一条拒绝回执后转 409。"""

    def __init__(self, policy: str, detail: str):
        self.policy = policy
        self.detail = detail
        super().__init__(detail)


def rules(conn):
    return conn.execute("SELECT * FROM ring_rules WHERE id=1").fetchone()


def stopped_policy(conn) -> str:
    """停录期间来帧的唯一去向：环规表为准，环境变量兜底，再兜底『丢弃』。"""
    row = rules(conn)
    try:
        val = row["stopped_policy"]
    except (IndexError, KeyError):
        val = None
    if val in STOPPED_POLICIES:
        return val
    return STOPPED_POLICY if STOPPED_POLICY in STOPPED_POLICIES else "丢弃"


def camera(conn, camera_id: int):
    row = conn.execute("SELECT * FROM cameras WHERE id=?", (camera_id,)).fetchone()
    if not row:
        raise HTTPException(404, "机位不存在")
    return row


def card_for(conn, camera_id: int):
    row = conn.execute("SELECT * FROM media_cards WHERE camera_id=?", (camera_id,)).fetchone()
    if not row:
        raise HTTPException(404, "这台机位没有卡")
    return row


def open_segment(conn, camera_id: int):
    return conn.execute(
        "SELECT * FROM segments WHERE camera_id=? AND state='写入中' ORDER BY id DESC LIMIT 1",
        (camera_id,),
    ).fetchone()


def _next_seq(conn, camera_id: int) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(seq),0)+1 AS n FROM segments WHERE camera_id=?",
        (camera_id,),
    ).fetchone()
    return int(row["n"])


def alloc_slot(conn, camera_id: int) -> int:
    card = card_for(conn, camera_id)
    rule = rules(conn)
    occupied = conn.execute(
        "SELECT slot_no FROM segments WHERE camera_id=? AND state IN ('写入中','已封口')",
        (camera_id,),
    ).fetchall()
    used = {int(r["slot_no"]) for r in occupied}
    for n in range(int(card["slot_count"])):
        if n not in used:
            return n
    if rule["full_policy"] != "覆盖最旧":
        raise HTTPException(409, "卡满，按停录停下")
    oldest = conn.execute(
        "SELECT * FROM segments WHERE camera_id=? AND state='已封口' ORDER BY seq ASC LIMIT 1",
        (camera_id,),
    ).fetchone()
    if not oldest:
        raise HTTPException(409, "没有可覆盖的封口片段")
    conn.execute("UPDATE segments SET state='已覆盖', index_state='作废' WHERE id=?", (oldest["id"],))
    conn.execute(
        "UPDATE index_lines SET state='作废', at=? WHERE segment_id=? AND state='已提交'",
        (now_iso(), oldest["id"]),
    )
    return int(oldest["slot_no"])


def _create_segment(conn, camera_id: int):
    """按原来的路开一个写入中新段（槽位分配 + 未提交索引行）。"""
    slot = alloc_slot(conn, camera_id)
    cur = conn.execute(
        """INSERT INTO segments(camera_id, slot_no, seq, state, frames, index_state, opened_at)
           VALUES (?,?,?,'写入中',0,'未提交',?)""",
        (camera_id, slot, _next_seq(conn, camera_id), now_iso()),
    )
    seg_id = cur.lastrowid
    conn.execute(
        "INSERT INTO index_lines(segment_id, state, at) VALUES (?,?,?)",
        (seg_id, "未提交", now_iso()),
    )
    return conn.execute("SELECT * FROM segments WHERE id=?", (seg_id,)).fetchone()


def _append_frame(conn, seg):
    """给一个段加一帧；到门槛即封口并把索引提交。返回 (最新段行, 是否本帧封口)。"""
    rule = rules(conn)
    target = int(rule["frames_per_seg"])
    frames = int(seg["frames"]) + 1
    if frames >= target:
        conn.execute(
            """UPDATE segments
               SET frames=?, state='已封口', index_state='已提交', sealed_at=?
               WHERE id=?""",
            (frames, now_iso(), seg["id"]),
        )
        conn.execute(
            "UPDATE index_lines SET state='已提交', at=? WHERE segment_id=? AND state='未提交'",
            (now_iso(), seg["id"]),
        )
        seg = conn.execute("SELECT * FROM segments WHERE id=?", (seg["id"],)).fetchone()
        return seg, True
    conn.execute("UPDATE segments SET frames=? WHERE id=?", (frames, seg["id"]))
    return conn.execute("SELECT * FROM segments WHERE id=?", (seg["id"],)).fetchone(), False


# ---------------------------------------------------------------- 回执 / 寄存账

def _add_batch(conn, camera_id: int, channel: str, fate: str, frame_count: int, state: str) -> int:
    cur = conn.execute(
        """INSERT INTO ingest_batches(camera_id, channel, fate, frame_count, state, at)
           VALUES (?,?,?,?,?,?)""",
        (camera_id, channel, fate, frame_count, state, now_iso()),
    )
    return int(cur.lastrowid)


def _add_receipt(conn, *, batch_id, camera_id, ordinal, outcome, policy=None, reason=None,
                 segment_id=None, frames_after=None, pending_after=None, detail=None) -> int:
    cur = conn.execute(
        """INSERT INTO frame_receipts
             (batch_id, camera_id, ordinal, at, outcome, reason, policy, segment_id,
              frames_after, pending_after, detail)
           VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
        (batch_id, camera_id, ordinal, now_iso(), outcome, reason, policy, segment_id,
         frames_after, pending_after, detail),
    )
    return int(cur.lastrowid)


def _pending_count(conn, camera_id: int) -> int:
    return int(conn.execute(
        "SELECT COUNT(*) AS c FROM pending_frames WHERE camera_id=? AND state='寄存'",
        (camera_id,),
    ).fetchone()["c"])


def _next_pending_ordinal(conn, camera_id: int) -> int:
    """寄存序号在本机位名下全局单调（含已吃/回滚行），保证按寄来顺序可重放。"""
    return int(conn.execute(
        "SELECT COALESCE(MAX(ordinal),0)+1 AS n FROM pending_frames WHERE camera_id=?",
        (camera_id,),
    ).fetchone()["n"])


def record_rejection_receipt(conn, camera_id: int, *, policy: str, detail: str,
                              channel: str = "页面单帧") -> int:
    """丢弃去向的拒绝回执：帧本身不落段、不寄存；只在采集回执账留一条拒绝凭证。"""
    camera(conn, camera_id)
    batch_id = _add_batch(conn, camera_id, channel, f"停录{policy}", 1, "已拒绝")
    _add_receipt(
        conn, batch_id=batch_id, camera_id=camera_id, ordinal=1, outcome="拒绝",
        policy=policy, reason=detail, detail=detail,
    )
    return batch_id


def _deposit_frame(conn, camera_id: int, *, channel: str, batch_id: int | None = None,
                   ordinal: int | None = None) -> dict:
    """停录 + 寄存：一帧进本机位名下的有序寄存账，不产生片段。"""
    if batch_id is None:
        batch_id = _add_batch(conn, camera_id, channel, "停录寄存", 1, "已受理")
    if ordinal is None:
        ordinal = _next_pending_ordinal(conn, camera_id)
    pending_id = int(conn.execute(
        """INSERT INTO pending_frames(camera_id, batch_id, ordinal, state, created_at, finalized_at)
           VALUES (?,?,?, '寄存', ?, ?)""",
        (camera_id, batch_id, ordinal, now_iso(), now_iso()),
    ).lastrowid)
    count = _pending_count(conn, camera_id)
    detail = "停录期间来帧已寄存在本机位名下；下次开录的第一段按寄来顺序先吃寄存"
    _add_receipt(
        conn, batch_id=batch_id, camera_id=camera_id, ordinal=ordinal, outcome="寄存",
        policy="寄存", pending_after=count, detail=detail,
    )
    return {
        "回执": "寄存",
        "camera_id": camera_id,
        "at": now_iso(),
        "batch_id": batch_id,
        "ordinal": ordinal,
        "pending_id": pending_id,
        "pending_count": count,
        "policy": "寄存",
        "detail": detail,
    }


def drain_pending(conn, camera_id: int) -> list[dict]:
    """
    开录时把本机位名下有效寄存帧按顺序吃进【开录后的新段】：
      - 每帧走与实时送帧同一条 _append_frame 门槛/封口逻辑；
      - 寄存够门槛会直接产生已封口+已提交段，余下寄存继续进下一段，绝不抹掉寄存；
      - 吃掉的寄存行标记 已吃 并指向所入段，留 provenance；
      - 若按下停录瞬间留有『写入中』半截段，不并入它（本单不改半截段去向），寄存另开新段。
    """
    rows = conn.execute(
        "SELECT * FROM pending_frames WHERE camera_id=? AND state='寄存' ORDER BY id ASC",
        (camera_id,),
    ).fetchall()
    drained: list[dict] = []
    seg = None
    for row in rows:
        if seg is None:
            seg = _create_segment(conn, camera_id)
        seg, sealed = _append_frame(conn, seg)
        conn.execute(
            "UPDATE pending_frames SET state='已吃', segment_id=?, consumed_at=? WHERE id=?",
            (seg["id"], now_iso(), row["id"]),
        )
        drained.append({
            "pending_id": int(row["id"]),
            "ordinal": int(row["ordinal"]),
            "segment_id": int(seg["id"]),
            "frames": int(seg["frames"]),
            "sealed": bool(sealed),
        })
        if sealed:
            seg = None  # 下一条寄存帧开新段
    return drained


def start_rec(conn, camera_id: int):
    cam = camera(conn, camera_id)
    conn.execute("UPDATE cameras SET rec_state='录制中' WHERE id=?", (camera_id,))
    drained = drain_pending(conn, camera_id)
    out = row_dict(camera(conn, camera_id))
    out["drained"] = drained
    return out


def stop_rec(conn, camera_id: int):
    camera(conn, camera_id)
    # 本单不改按下停录瞬间半截段变成什么：只翻机位状态，不封口、不空洞在写段。
    conn.execute("UPDATE cameras SET rec_state='停录' WHERE id=?", (camera_id,))
    return row_dict(camera(conn, camera_id))


def push_frame(conn, camera_id: int):
    """页面『送入一帧』的单帧路（一个 HTTP 笔 = 一帧）。"""
    cam = camera(conn, camera_id)
    if cam["rec_state"] != "录制中":
        policy = stopped_policy(conn)
        if policy == "寄存":
            return _deposit_frame(conn, camera_id, channel="页面单帧")
        raise StoppedFrameRejected(
            policy=policy,
            detail=f"机位「{cam['name']}」已停录：停录期间送来的帧按『{policy}』去向拒绝，"
                   f"不写已封口旧段、不进寄存",
        )

    seg = open_segment(conn, camera_id)
    if not seg:
        seg = _create_segment(conn, camera_id)
    seg, sealed = _append_frame(conn, seg)
    batch_id = _add_batch(conn, camera_id, "页面单帧", "录制入段", 1, "已受理")
    _add_receipt(
        conn, batch_id=batch_id, camera_id=camera_id, ordinal=1, outcome="入段",
        segment_id=seg["id"], frames_after=int(seg["frames"]),
    )
    out = row_dict(seg)
    out["回执"] = "入段"
    out["sealed_this_frame"] = bool(sealed)
    return out


def push_batch(conn, camera_id: int, frame_count: int) -> dict:
    """
    采集一笔送多帧：整笔在调用方的一个事务里提交，断在半路则整笔回滚（回到这笔之前）。
    返回每帧回执；停录 + 丢弃时每帧都是『拒绝』，但批次本身被受理记账。
    """
    cam = camera(conn, camera_id)
    n = int(frame_count)
    if cam["rec_state"] != "录制中":
        policy = stopped_policy(conn)
        if policy == "寄存":
            batch_id = _add_batch(conn, camera_id, "采集批次", "停录寄存", n, "已受理")
            base = _next_pending_ordinal(conn, camera_id) - 1
            receipts = []
            count = 0
            for k in range(1, n + 1):
                r = _deposit_frame(conn, camera_id, channel="采集批次",
                                   batch_id=batch_id, ordinal=base + k)
                receipts.append(r)
                count = r["pending_count"]
            return {
                "回执": "批次", "camera_id": camera_id, "batch_id": batch_id,
                "fate": "停录寄存", "frame_count": n, "receipts": receipts,
                "pending_count_after": count,
            }
        batch_id = _add_batch(conn, camera_id, "采集批次", f"停录{policy}", n, "已拒绝")
        receipts = []
        detail = f"机位「{cam['name']}」已停录：本笔 {n} 帧按『{policy}』去向整笔拒绝，不写段、不寄存"
        for k in range(1, n + 1):
            _add_receipt(
                conn, batch_id=batch_id, camera_id=camera_id, ordinal=k, outcome="拒绝",
                policy=policy, reason=detail, detail=detail,
            )
            receipts.append({"回执": "拒绝", "outcome": "拒绝", "ordinal": k,
                             "policy": policy, "reason": detail})
        return {
            "回执": "批次", "camera_id": camera_id, "batch_id": batch_id,
            "fate": f"停录{policy}", "frame_count": n, "receipts": receipts,
            "pending_count_after": _pending_count(conn, camera_id),
        }

    # 录制中：整笔顺序入段，允许跨门槛自动封口/开新段
    batch_id = _add_batch(conn, camera_id, "采集批次", "录制入段", n, "已受理")
    receipts = []
    seg = None
    for k in range(1, n + 1):
        seg = open_segment(conn, camera_id)
        if not seg:
            seg = _create_segment(conn, camera_id)
        seg, sealed = _append_frame(conn, seg)
        _add_receipt(
            conn, batch_id=batch_id, camera_id=camera_id, ordinal=k, outcome="入段",
            segment_id=seg["id"], frames_after=int(seg["frames"]),
        )
        r = row_dict(seg)
        r["回执"] = "入段"
        r["ordinal"] = k
        r["sealed_this_frame"] = bool(sealed)
        receipts.append(r)
    return {
        "回执": "批次", "camera_id": camera_id, "batch_id": batch_id,
        "fate": "录制入段", "frame_count": n, "receipts": receipts,
        "segment": row_dict(seg) if seg is not None else None,
    }


def list_receipts(conn, camera_id: int | None = None) -> list[dict]:
    if camera_id is None:
        rows = conn.execute(
            """SELECT r.*, c.name AS camera_name
               FROM frame_receipts r JOIN cameras c ON c.id=r.camera_id
               ORDER BY r.id DESC"""
        ).fetchall()
    else:
        rows = conn.execute(
            """SELECT r.*, c.name AS camera_name
               FROM frame_receipts r JOIN cameras c ON c.id=r.camera_id
               WHERE r.camera_id=? ORDER BY r.id DESC""",
            (camera_id,),
        ).fetchall()
    return [row_dict(r) for r in rows]


def pending_ledger(conn, camera_id: int) -> dict:
    cam = camera(conn, camera_id)
    rows = conn.execute(
        "SELECT * FROM pending_frames WHERE camera_id=? AND state='寄存' ORDER BY id ASC",
        (camera_id,),
    ).fetchall()
    consumed = int(conn.execute(
        "SELECT COUNT(*) AS c FROM pending_frames WHERE camera_id=? AND state='已吃'",
        (camera_id,),
    ).fetchone()["c"])
    rolled = int(conn.execute(
        "SELECT COUNT(*) AS c FROM pending_frames WHERE camera_id=? AND state='回滚'",
        (camera_id,),
    ).fetchone()["c"])
    return {
        "camera": row_dict(cam),
        "camera_id": camera_id,
        "camera_name": cam["name"],
        "rec_state": cam["rec_state"],
        "policy": stopped_policy(conn),
        "pending_count": len(rows),
        "pending": [row_dict(r) for r in rows],
        "consumed_count": consumed,
        "rolled_back_count": rolled,
    }


def power_cut(conn, camera_id: int):
    camera(conn, camera_id)
    seg = open_segment(conn, camera_id)
    if seg:
        conn.execute("UPDATE segments SET state='空洞' WHERE id=?", (seg["id"],))
        conn.execute("UPDATE cameras SET rec_state='停录' WHERE id=?", (camera_id,))
        result = "在写片段变成空洞，索引仍未提交"
        seg_id = seg["id"]
    else:
        result = "没有在写片段"
        seg_id = None
    cur = conn.execute(
        "INSERT INTO power_cuts(camera_id, segment_id, result, at) VALUES (?,?,?,?)",
        (camera_id, seg_id, result, now_iso()),
    )
    return row_dict(conn.execute("SELECT * FROM power_cuts WHERE id=?", (cur.lastrowid,)).fetchone())


def ring_face(conn, camera_id: int):
    card = card_for(conn, camera_id)
    segs = conn.execute(
        """SELECT * FROM segments
           WHERE camera_id=? AND state IN ('写入中','已封口','空洞')
           ORDER BY id DESC""",
        (camera_id,),
    ).fetchall()
    by_slot = {}
    for s in segs:
        by_slot.setdefault(int(s["slot_no"]), s)
    slots = []
    for n in range(int(card["slot_count"])):
        s = by_slot.get(n)
        slots.append(
            {
                "slot_no": n,
                "state": s["state"] if s else "空",
                "seq": s["seq"] if s else None,
                "frames": s["frames"] if s else 0,
                "index_state": s["index_state"] if s else None,
                "segment_id": s["id"] if s else None,
            }
        )
    pending_count = _pending_count(conn, camera_id)
    return {
        "camera": row_dict(camera(conn, camera_id)),
        "card": row_dict(card),
        "rules": row_dict(rules(conn)),
        "slots": slots,
        "pending_count": pending_count,
        "pending_policy": stopped_policy(conn),
    }
