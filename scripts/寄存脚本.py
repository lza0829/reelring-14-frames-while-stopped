#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
寄存脚本 —— 环录匣（reelring）「停录期间来帧」走查与验收脚本

这不是离线信箱：脚本会
  1. 用真实解释器拉起真实的 uvicorn/FastAPI 进程（后端代码就是 /workspace/backend）；
  2. 走页面同一条 HTTP 路：机位停录/开录、采集送帧、环规切去向、片段册、索引、回执、环面/卡面；
  3. 直接打开圆盘上的 SQLite 文件核对账目（segments / index_lines / frame_receipts / pending_frames）；
  4. 用裸 socket 模拟「送帧送到一半掐断」，断言这笔整体回到之前；
  5. 杀掉并重新拉起进程，断言丢掉/寄存的结果与旧段已提交索引在重启后仍在。

同一份走查分别按两种「所听的去向」跑两遍，且期望必须相反：
  丢弃：停录送帧被拒绝（409 + 拒绝回执），不留段、不寄存；再开录后的新段只从开录后的新帧算起（1 帧）。
  寄存：停录来帧按序寄存在本名下（不是写入中片段）；开录后第一段先吃光寄存（2 帧）再收新帧（+1），
        所以同一剧本的新段是 3 帧；寄存刚好够门槛时，开录后应出现 4 帧已封口，而不是被抹掉。

用法：
  /tmp/reelring-venv/bin/python scripts/寄存脚本.py                # 两种去向各跑一套（默认）
  python3 scripts/寄存脚本.py --policy 寄存
  python3 scripts/寄存脚本.py --policy 丢弃 --backend-dir /path/to/backend

退出码 0 = 全部断言通过；非 0 = 有失败（先在旧采集回执上失败、改到与去向一致后再算过，正是本脚本的红/绿循环）。
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import sqlite3
import struct
import subprocess
import sys
import time
import traceback
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import quote

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
DEFAULT_BACKEND = Path(os.environ.get("REELRING_BACKEND_DIR", str(REPO_ROOT / "backend")))
RUN_ROOT = Path(os.environ.get("REELRING_RUN_ROOT", "/tmp/reelring-script-runs"))
POLICIES = ["丢弃", "寄存"]

# ---------------------------------------------------------------- 断言账本

CHECKS: list[tuple[str, bool, str]] = []
SKIPS: list[str] = []


def check(cond: bool, name: str, detail: str = "") -> bool:
    CHECKS.append((name, bool(cond), detail))
    mark = "PASS" if cond else "FAIL"
    line = f"  [{mark}] {name}"
    if not cond and detail:
        line += f"\n         └─ {detail}"
    print(line, flush=True)
    return bool(cond)


def skip(name: str) -> None:
    SKIPS.append(name)
    print(f"  [SKIP] {name}", flush=True)


# ---------------------------------------------------------------- HTTP / 进程 / 圆盘

class Api:
    def __init__(self, base: str):
        self.base = base.rstrip("/")

    def call(self, method: str, path: str, body=None, timeout: float = 15.0):
        # 路径里的中文（/api/采集/送帧 等）必须百分号编码，query 部分保持原样
        if "?" in path:
            path_part, query = path.split("?", 1)
            url = self.base + quote(path_part, safe="/") + "?" + query
        else:
            url = self.base + quote(path, safe="/")
        data = None
        headers = {}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8", "replace")
                try:
                    return resp.status, json.loads(raw) if raw else None
                except json.JSONDecodeError:
                    return resp.status, {"_raw": raw}
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", "replace")
            try:
                return e.code, json.loads(raw) if raw else {"_raw": raw}
            except json.JSONDecodeError:
                return e.code, {"_raw": raw}
        except Exception as e:  # 连接失败等——交给断言记录
            return 0, {"_transport_error": f"{type(e).__name__}: {e}"}


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = int(s.getsockname()[1])
    s.close()
    return port


class Server:
    """一个真实的 uvicorn 进程 + 一个独立圆盘（SQLite 文件）。"""

    def __init__(self, tag: str, db_path: Path, backend_dir: Path, policy_env: str | None = None):
        self.tag = tag
        self.db_path = Path(db_path)
        self.backend_dir = Path(backend_dir)
        self.port = free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self.log_path = RUN_ROOT / f"server-{tag}.log"
        self.proc: subprocess.Popen | None = None
        self._logf = None
        self.policy_env = policy_env

    def _tail_log(self, n: int = 25) -> str:
        try:
            text = self.log_path.read_text(encoding="utf-8", errors="replace")
            return "\n".join(text.splitlines()[-n:])
        except Exception as e:
            return f"(读不到服务日志 {self.log_path}: {e})"

    def start(self) -> None:
        RUN_ROOT.mkdir(parents=True, exist_ok=True)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        env = os.environ.copy()
        env["REELRING_DB"] = str(self.db_path)
        if self.policy_env:
            env["REELRING_STOPPED_POLICY"] = self.policy_env
        self._logf = open(self.log_path, "wb")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(self.port)],
            cwd=str(self.backend_dir),
            env=env,
            stdout=self._logf,
            stderr=subprocess.STDOUT,
        )
        api = Api(self.base)
        deadline = time.time() + 45
        last_err = ""
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"[{self.tag}] 服务进程提前退出，日志尾部:\n{self._tail_log()}")
            st, data = api.call("GET", "/api/健康", timeout=3)
            if st == 200 and isinstance(data, dict) and data.get("状态") == "正常":
                return
            last_err = f"status={st} data={data}"
            time.sleep(0.4)
        raise TimeoutError(f"[{self.tag}] 服务 45s 内未就绪（{last_err}），日志尾部:\n{self._tail_log()}")

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()  # SIGTERM：优雅关停，SQLite 落盘
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                try:
                    self.proc.wait(timeout=10)
                except Exception:
                    pass
        if self._logf is not None:
            try:
                self._logf.close()
            except Exception:
                pass

    def restart(self) -> None:
        self.stop()
        time.sleep(0.8)
        self.start()


def disk(db_path: Path) -> dict:
    """直接读圆盘 SQLite，返回各本账的真实行；任何异常都带 error 返回，不炸脚本。"""
    snap: dict = {"ok": False}
    try:
        conn = sqlite3.connect(str(db_path), timeout=10)
        conn.row_factory = sqlite3.Row
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        snap["tables"] = tables
        snap["rule"] = dict(conn.execute("SELECT * FROM ring_rules WHERE id=1").fetchone()) \
            if conn.execute("SELECT COUNT(*) FROM ring_rules").fetchone()[0] else None
        snap["segments"] = [dict(r) for r in conn.execute("SELECT * FROM segments ORDER BY id").fetchall()]
        snap["index_lines"] = [dict(r) for r in conn.execute("SELECT * FROM index_lines ORDER BY id").fetchall()]
        snap["cameras"] = [dict(r) for r in conn.execute("SELECT * FROM cameras ORDER BY id").fetchall()]
        snap["receipts"] = [dict(r) for r in conn.execute(
            "SELECT * FROM frame_receipts ORDER BY id").fetchall()] if "frame_receipts" in tables else None
        snap["pending"] = [dict(r) for r in conn.execute(
            "SELECT * FROM pending_frames ORDER BY id").fetchall()] if "pending_frames" in tables else None
        snap["batches"] = [dict(r) for r in conn.execute(
            "SELECT * FROM ingest_batches ORDER BY id").fetchall()] if "ingest_batches" in tables else None
        conn.close()
        snap["ok"] = True
    except Exception as e:
        snap["error"] = f"{type(e).__name__}: {e}"
    return snap


def seg_map(api: Api) -> dict:
    st, data = api.call("GET", "/api/片段")
    if st == 200 and isinstance(data, list):
        return {int(r["id"]): r for r in data}
    return {}


def receipts_of(api: Api, camera_id: int):
    st, data = api.call("GET", f"/api/采集/回执?camera_id={camera_id}")
    return data if st == 200 and isinstance(data, list) else None


def pending_of(api: Api, camera_id: int):
    st, data = api.call("GET", f"/api/寄存?camera_id={camera_id}")
    return data if st == 200 and isinstance(data, dict) else None


def raw_cut_mid_batch(port: int, camera_id: int, frames: int = 2, prefix_len: int = 26) -> None:
    """
    模拟采集链路在一笔送帧送到一半时被掐断：
    裸 TCP 连上，发出请求行+头+半截 JSON 体，声明的 Content-Length 比实际发出的长，
    然后 RST 关闭。服务端永远收不齐这笔，处理函数不会提交任何东西。
    """
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(5)
    try:
        sock.connect(("127.0.0.1", port))
        full_body = json.dumps({"camera_id": camera_id, "frames": frames}, ensure_ascii=False)
        prefix = full_body.encode("utf-8")[:prefix_len]
        target = quote("/api/采集/送批", safe="/")
        header = (
            f"POST {target} HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{port}\r\n"
            f"Content-Type: application/json; charset=utf-8\r\n"
            f"Content-Length: {len(prefix) + 48}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode("utf-8")
        sock.sendall(header + prefix)
        time.sleep(0.2)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        sock.close()
    except Exception:
        try:
            sock.close()
        except Exception:
            pass
    time.sleep(0.7)


def build_s2_fixture(db_path: Path, policy: str, backend_dir: Path) -> None:
    """
    构造第二条走查（只属于停录后来帧）的前置圆盘：
    前挡恰好 1 段 4 帧已封口、索引已提交、机位停录；后挡无段。
    用后端自己的 init_schema 建表（不是另造信箱/假库），再按 seed 同款形状落前置账。
    """
    db_path.parent.mkdir(parents=True, exist_ok=True)
    for suffix in ("", "-wal", "-shm"):
        p = Path(str(db_path) + suffix)
        if p.exists():
            p.unlink()
    if str(backend_dir) not in sys.path:
        sys.path.insert(0, str(backend_dir))
    os.environ["REELRING_DB"] = str(db_path)
    # 用脚本自己的连接执行后端真实的 init_schema（不依赖 app.config 里绑定的 DB_PATH，
    # 这样同一进程连跑两种去向也不会串库）。
    from app.db import init_schema  # type: ignore

    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        init_schema(conn)
        cols = {r[1] for r in conn.execute("PRAGMA table_info(ring_rules)").fetchall()}
        if "stopped_policy" in cols:
            conn.execute(
                "INSERT INTO ring_rules(id, frames_per_seg, full_policy, stopped_policy) VALUES (1,4,'覆盖最旧',?)",
                (policy,),
            )
        else:  # 红阶段：被测代码还是旧 schema，没有去向列
            conn.execute(
                "INSERT INTO ring_rules(id, frames_per_seg, full_policy) VALUES (1,4,'覆盖最旧')"
            )
        conn.execute("INSERT INTO cameras(id,name,mount,rec_state) VALUES (1,'前挡','前风挡','停录')")
        conn.execute("INSERT INTO cameras(id,name,mount,rec_state) VALUES (2,'后挡','后风挡','停录')")
        conn.execute("INSERT INTO media_cards(camera_id,label,slot_count) VALUES (1,'前卡',6)")
        conn.execute("INSERT INTO media_cards(camera_id,label,slot_count) VALUES (2,'后卡',4)")
        conn.execute(
            """INSERT INTO segments(id,camera_id,slot_no,seq,state,frames,index_state,opened_at,sealed_at)
               VALUES (1,1,0,1,'已封口',4,'已提交','2026-12-01T01:00:00Z','2026-12-01T01:04:00Z')"""
        )
        conn.execute(
            "INSERT INTO index_lines(segment_id,state,at) VALUES (1,'已提交','2026-12-01T01:04:00Z')"
        )
        conn.commit()
    finally:
        conn.close()


def old_front_book(snap: dict, camera_id: int = 1):
    """返回某机位已封口旧段的不可变指纹：{seg_id: (frames,state,index_state,sealed_at)} 及索引状态。"""
    segs = {
        s["id"]: (s["frames"], s["state"], s["index_state"], s["sealed_at"])
        for s in snap.get("segments", [])
        if s["camera_id"] == camera_id and s["state"] == "已封口"
    }
    idx = {
        i["segment_id"]: i["state"]
        for i in snap.get("index_lines", [])
        if i["segment_id"] in segs
    }
    return segs, idx


# ---------------------------------------------------------------- 走查 A：页面主剧本（随仓 seed：前挡已有两段 4 帧封口）

def walkthrough_a(policy: str, server: Server) -> dict:
    api = Api(server.base)
    tag = f"A/{policy}"
    print(f"\n===== 走查 A（页面主剧本，随仓初始圆盘）去向={policy} =====", flush=True)

    st, health = api.call("GET", "/api/健康")
    check(st == 200 and health.get("状态") == "正常", f"{tag} 服务健康", f"status={st} health={health}")

    # 环规切到所听去向（页面「环规」页同一条 POST）
    st, rule = api.call("POST", "/api/环规", {
        "frames_per_seg": 4, "full_policy": "覆盖最旧", "stopped_policy": policy})
    check(st == 200 and isinstance(rule, dict) and rule.get("stopped_policy") == policy,
          f"{tag} 环规可把停录来帧去向切到「{policy}」",
          f"status={st} rule={rule}（旧代码没有 stopped_policy 字段时这里会红）")

    before = disk(server.db_path)
    check(before["ok"], f"{tag} 圆盘可读", before.get("error", ""))
    old_segs, old_idx = old_front_book(before, 1)
    check(len(old_segs) == 2 and all(v[0] == 4 and v[2] == "已提交" for v in old_segs.values())
          and all(v == "已提交" for v in old_idx.values()),
          f"{tag} 前置：前挡两段旧封口均 4 帧、索引已提交",
          f"old_segs={old_segs} old_idx={old_idx}")
    cam2_seg_before = [s for s in before["segments"] if s["camera_id"] == 2]
    check(len(cam2_seg_before) == 0, f"{tag} 前置：后挡尚无片段", f"cam2={cam2_seg_before}")
    receipts_c1_before = len([r for r in (before.get("receipts") or []) if r["camera_id"] == 1])

    # —— 后挡在前挡停录期间仍在录：先把后挡开录并送两帧 ——
    st, c2 = api.call("POST", "/api/机位/2/开录")
    check(st == 200 and c2.get("rec_state") == "录制中", f"{tag} 后挡开录（后挡这段时间仍在录）", f"{st} {c2}")
    rear_frames = []
    rear_seg_id = None
    for k in (1, 2):
        st, r = api.call("POST", "/api/采集/送帧", {"camera_id": 2})
        ok = st == 200 and isinstance(r, dict) and r.get("frames") == k and r.get("state") == "写入中"
        check(ok, f"{tag} 后挡第 {k} 帧进后挡自己的段（回执 frames={k}）", f"status={st} resp={r}")
        rear_frames.append(r if isinstance(r, dict) else {})
        rear_seg_id = (r or {}).get("id", rear_seg_id)
    smap = seg_map(api)
    rear_segs = [s for s in smap.values() if s["camera_id"] == 2]
    check(len(rear_segs) == 1 and rear_segs[0]["id"] == rear_seg_id and rear_segs[0]["frames"] == 2,
          f"{tag} 后挡两帧只出现在后挡唯一新段（frames=2），不进前挡",
          f"rear_segs={rear_segs}")
    d1 = disk(server.db_path)
    check(all(p["camera_id"] != 2 for p in (d1.get("pending") or [])),
          f"{tag} 后挡在录帧不产生寄存账", f"pending={d1.get('pending')}")
    old_segs_now, old_idx_now = old_front_book(d1, 1)
    check(old_segs_now == old_segs and old_idx_now == old_idx,
          f"{tag} 后挡送帧期间前挡旧封口段指纹不变", f"before={old_segs} after={old_segs_now}")

    # —— 页面动作：前挡按停录 ——
    st, c1 = api.call("POST", "/api/机位/1/停录")
    check(st == 200 and c1.get("rec_state") == "停录", f"{tag} 前挡按停录", f"status={st} {c1}")

    # —— 采集在停录期间送来两帧（页面「送入一帧」同款端点，点两次）——
    stopped_resps = []
    for k in (1, 2):
        st, r = api.call("POST", "/api/采集/送帧", {"camera_id": 1})
        stopped_resps.append((st, r))
        if policy == "寄存":
            ok = st == 200 and isinstance(r, dict) and r.get("回执") == "寄存" \
                and r.get("pending_count") == k
            check(ok, f"{tag} 停录第 {k} 帧被收下并寄存（回执 寄存，寄存数={k}）",
                  f"status={st} resp={r}")
        else:
            detail = str(r.get("detail", "")) if isinstance(r, dict) else ""
            ok = st == 409 and any(w in detail for w in ("停录", "未在录制", "丢弃"))
            check(ok, f"{tag} 丢弃去向：停录第 {k} 帧被拒绝（409 回执），账上不留帧",
                  f"status={st} resp={r}")

    # 寄存账顺序
    pend = pending_of(api, 1)
    if policy == "寄存":
        ok = pend is not None and pend.get("pending_count") == 2 \
            and [p["ordinal"] for p in pend.get("pending", [])] == [1, 2]
        check(ok, f"{tag} 寄存账在本名下按寄来顺序存两帧（不是一段写入中）", f"pending={pend}")
    else:
        check(pend is not None and pend.get("pending_count") == 0,
              f"{tag} 丢弃去向：寄存账为空", f"pending={pend}")

    # 采集回执账必须能看出这两帧的去向
    rcpts = receipts_of(api, 1)
    new_rcpts = [r for r in (rcpts or []) if r.get("camera_id") == 1]
    if policy == "寄存":
        outcomes = [r.get("outcome") for r in new_rcpts[:2]] if rcpts else []
        check(rcpts is not None and sum(1 for r in new_rcpts if r.get("outcome") == "寄存") >= 2,
              f"{tag} 采集回执记录两条『寄存』，可据此看出停录帧没钻旧段",
              f"receipts={new_rcpts}")
    else:
        rejected = [r for r in new_rcpts if r.get("outcome") == "拒绝" and r.get("policy") == "丢弃"]
        check(rcpts is not None and len(rejected) >= 2,
              f"{tag} 采集回执记录两条『拒绝/丢弃』，停录送帧被拒可查",
              f"receipts={new_rcpts}")

    # 核心不变量：已封口旧段的帧数与索引保持已提交
    d2 = disk(server.db_path)
    old_segs_after, old_idx_after = old_front_book(d2, 1)
    check(old_segs_after == old_segs and old_idx_after == old_idx,
          f"{tag} 停录两帧后：旧封口段帧数/状态/封口时间与已提交索引逐字段不变",
          f"before={old_segs} {old_idx}；after={old_segs_after} {old_idx_after}")
    smap = seg_map(api)
    front_old_api = {i: smap[i] for i in old_segs if i in smap}
    check(all(s["frames"] == 4 and s["state"] == "已封口" and s["index_state"] == "已提交"
              for s in front_old_api.values()),
          f"{tag} 片段册（页面 /片段）里旧段仍是 4 帧、已封口、索引已提交",
          f"api_old={front_old_api}")
    writing_for_front = [s for s in smap.values() if s["camera_id"] == 1 and s["state"] == "写入中"]
    check(len(writing_for_front) == 0,
          f"{tag} 寄存帧没有变成一段写入中（停录期间前挡无写入中段）",
          f"writing={writing_for_front}")
    face_st, face = api.call("GET", "/api/环面?camera_id=1")
    if policy == "寄存":
        check(face_st == 200 and face.get("pending_count") == 2,
              f"{tag} 环面能看到前挡名下寄存 2 帧", f"face={face}")
    else:
        check(face_st == 200 and face.get("pending_count", 0) == 0,
              f"{tag} 环面前挡寄存数为 0", f"face={face}")

    # —— 断笔回滚：新登记一台机位，发「刚好够门槛(4)」的一笔，送到一半掐断 ——
    st, cut_cam = api.call("POST", "/api/机位", {"name": "门槛断笔机", "mount": "侧向"})
    check(st == 200 and cut_cam.get("id"), f"{tag} 登记断笔测试机位", f"status={st} {cut_cam}")
    cut_cid = cut_cam.get("id")
    dcut0 = disk(server.db_path)
    cut_segs0 = [s for s in dcut0["segments"] if s["camera_id"] == cut_cid]
    cut_pend0 = [p for p in (dcut0.get("pending") or []) if p["camera_id"] == cut_cid]
    cut_rcpt0 = len([r for r in (dcut0.get("receipts") or []) if r["camera_id"] == cut_cid])
    raw_cut_mid_batch(server.port, cut_cid, frames=4)
    dcut1 = disk(server.db_path)
    cut_segs1 = [s for s in dcut1["segments"] if s["camera_id"] == cut_cid]
    cut_pend1 = [p for p in (dcut1.get("pending") or []) if p["camera_id"] == cut_cid]
    cut_rcpt1 = len([r for r in (dcut1.get("receipts") or []) if r["camera_id"] == cut_cid])
    check(cut_segs1 == cut_segs0 and cut_pend1 == cut_pend0 and cut_rcpt1 == cut_rcpt0,
          f"{tag} 门槛数量的一笔送到一半断开：片段/寄存/回执都回到这笔之前",
          f"seg {cut_segs0}->{cut_segs1}；pend {len(cut_pend0)}->{len(cut_pend1)}；"
          f"rcpt {cut_rcpt0}->{cut_rcpt1}")

    # —— 寄存专属：寄存本身够门槛，开录即出现已封口，而不是抹掉寄存 ——
    if policy == "寄存":
        st, tcam = api.call("POST", "/api/机位", {"name": "门槛足帧机", "mount": "侧向"})
        tcid = tcam.get("id")
        check(st == 200 and tcid, f"{tag} 登记门槛足帧机位", f"{st} {tcam}")
        st, batch = api.call("POST", "/api/采集/送批", {"camera_id": tcid, "frames": 4})
        check(st == 200 and isinstance(batch, dict) and batch.get("fate") == "停录寄存"
              and batch.get("pending_count_after") == 4 and len(batch.get("receipts", [])) == 4,
              f"{tag} 停录下一笔送满门槛 4 帧，全部寄存", f"status={st} batch={batch}")
        dt0 = disk(server.db_path)
        check(not [s for s in dt0["segments"] if s["camera_id"] == tcid],
              f"{tag} 开录前这 4 帧只是寄存，没有变成片段", "寄存不应生成 segments 行")
        st, _ = api.call("POST", f"/api/机位/{tcid}/开录")
        check(st == 200, f"{tag} 门槛足帧机位开录", f"status={st}")
        dt1 = disk(server.db_path)
        t_sealed = [s for s in dt1["segments"] if s["camera_id"] == tcid and s["state"] == "已封口"]
        t_pending = [p for p in (dt1.get("pending") or []) if p["camera_id"] == tcid]
        t_idx_ok = all(
            any(i["segment_id"] == s["id"] and i["state"] == "已提交" for i in dt1["index_lines"])
            for s in t_sealed)
        check(len(t_sealed) == 1 and t_sealed[0]["frames"] == 4
              and t_sealed[0]["index_state"] == "已提交" and t_idx_ok,
              f"{tag} 寄存够门槛：开录后第一段直接是 4 帧已封口+索引已提交（寄存没被抹掉）",
              f"sealed={t_sealed}")
        sealed_id = t_sealed[0]["id"] if t_sealed else None
        check(len(t_pending) == 4 and all(p["state"] == "已吃" and p["segment_id"] == sealed_id
                                           for p in t_pending),
              f"{tag} 4 条寄存全部按序吃进该封口段并留 provenance", f"pending={t_pending}")
        st, live = api.call("POST", "/api/采集/送帧", {"camera_id": tcid})
        tmap = seg_map(api)
        t_new = [s for s in tmap.values() if s["camera_id"] == tcid and s["state"] == "写入中"]
        check(st == 200 and isinstance(live, dict) and live.get("id") != sealed_id
              and live.get("frames") == 1 and len(t_new) == 1 and t_new[0]["frames"] == 1,
              f"{tag} 封口之后的开录新帧走新段（1 帧写入中），封口段仍 4 帧",
              f"live={live} new_writing={t_new} sealed_id={sealed_id}")
    else:
        skip(f"{tag} 门槛足帧封口走查（仅寄存去向）")

    # —— 主剧本高潮：前挡开录，再送一帧新帧 ——
    st, _ = api.call("POST", "/api/机位/1/开录")
    check(st == 200, f"{tag} 前挡重新开录", f"status={st}")

    if policy == "寄存":
        pend_after_start = pending_of(api, 1)
        smap0 = seg_map(api)
        drain_seg = [s for s in smap0.values() if s["camera_id"] == 1 and s["state"] == "写入中"]
        check(pend_after_start is not None and pend_after_start.get("pending_count") == 0,
              f"{tag} 开录即把寄存全部吃光（有效寄存数归零）", f"pending={pend_after_start}")
        check(len(drain_seg) == 1 and drain_seg[0]["frames"] == 2
              and drain_seg[0]["seq"] == 3 and drain_seg[0]["slot_no"] == 2,
              f"{tag} 开录后第一段是新段（seq3/槽2），先装入寄存两帧（frames=2）",
              f"drain_seg={drain_seg}")
    else:
        smap0 = seg_map(api)
        check(len([s for s in smap0.values() if s["camera_id"] == 1]) == 2,
              f"{tag} 丢弃去向无寄存可吃：开录本身不开段，前挡仍是原来两段",
              f"front_segs={[s for s in smap0.values() if s['camera_id']==1]}")

    st, new_resp = api.call("POST", "/api/采集/送帧", {"camera_id": 1})
    expected_frames = 3 if policy == "寄存" else 1
    observed_frames = (new_resp or {}).get("frames") if isinstance(new_resp, dict) else None
    check(st == 200 and isinstance(new_resp, dict)
          and new_resp.get("frames") == expected_frames and new_resp.get("state") == "写入中"
          and new_resp.get("index_state") == "未提交",
          f"{tag} 开录后再送一帧：新段帧数={expected_frames}"
          f"（{'两帧寄存+这一帧' if policy == '寄存' else '只从开录后的这一帧算起'}），实测={observed_frames}",
          f"status={st} resp={new_resp}")
    check(isinstance(new_resp, dict) and new_resp.get("回执") == "入段",
          f"{tag} 入段采集回执带统一『回执=入段』标记（回执账与片段同笔）",
          f"resp={new_resp}")
    new_seg_id = (new_resp or {}).get("id")

    # 旧段终检 + 新段不碰旧段
    d3 = disk(server.db_path)
    old_final_segs, old_final_idx = old_front_book(d3, 1)
    check(old_final_segs == old_segs and old_final_idx == old_idx,
          f"{tag} 全程结束：旧封口段帧数与已提交索引仍是已提交",
          f"final={old_final_segs} {old_final_idx}")
    check(new_seg_id not in old_segs, f"{tag} 新段是新 id，没有改写旧段索引", f"new_id={new_seg_id} old={list(old_segs)}")
    rear_final = [s for s in d3["segments"] if s["camera_id"] == 2]
    check(len(rear_final) == 1 and rear_final[0]["frames"] == 2,
          f"{tag} 后挡自己的段始终只有那两帧", f"rear={rear_final}")

    # —— 重启进程：结果还在，旧段索引仍已提交 ——
    receipts_before_restart = len(d3.get("receipts") or [])
    server.restart()
    api = Api(server.base)
    st, health = api.call("GET", "/api/健康")
    check(st == 200 and health.get("状态") == "正常", f"{tag} 进程拉起后服务健康", f"status={st}")
    st, cams = api.call("GET", "/api/机位")
    cmap = {c["id"]: c for c in (cams or [])} if isinstance(cams, list) else {}
    check(cmap.get(1, {}).get("rec_state") == "录制中" and cmap.get(2, {}).get("rec_state") == "录制中",
          f"{tag} 重启后机位状态仍在（前/后挡录制中）", f"cams={cmap}")
    d4 = disk(server.db_path)
    old_r, old_i = old_front_book(d4, 1)
    check(old_r == old_segs and old_i == old_idx,
          f"{tag} 重启后旧段仍是 4 帧已封口、索引仍已提交", f"old={old_r} {old_i}")
    smap = seg_map(api)
    new_after = smap.get(new_seg_id) if new_seg_id else None
    check(new_after is not None and new_after["frames"] == expected_frames
          and new_after["camera_id"] == 1,
          f"{tag} 重启后新段结果还在：frames={expected_frames}", f"new_after={new_after}")
    rear_after = [s for s in smap.values() if s["camera_id"] == 2]
    check(len(rear_after) == 1 and rear_after[0]["frames"] == 2,
          f"{tag} 重启后后挡段仍在且帧数不变", f"rear={rear_after}")
    rcpts_after = receipts_of(api, 1)
    check(rcpts_after is not None and len(rcpts_after) >= 2
          and len(d4.get("receipts") or []) == receipts_before_restart,
          f"{tag} 重启后采集回执账还在（条数 {receipts_before_restart}）",
          f"api_count={None if rcpts_after is None else len(rcpts_after)} "
          f"disk_count={len(d4.get('receipts') or [])}")
    if policy == "寄存":
        pend_after = pending_of(api, 1)
        eaten = [p for p in (d4.get("pending") or []) if p["camera_id"] == 1]
        check(pend_after is not None and pend_after.get("pending_count") == 0
              and all(p["state"] == "已吃" and p["segment_id"] == new_seg_id for p in eaten),
              f"{tag} 重启后寄存消化关系仍在（两帧指向新段 {new_seg_id}）", f"pending={eaten}")

    return {"new_frames": observed_frames, "new_seg_id": new_seg_id, "port": server.port}


# ---------------------------------------------------------------- 走查 B：只属于停录后来帧的补充走查（恰好一段 4 帧旧封口）

def walkthrough_b(policy: str, server: Server) -> dict:
    api = Api(server.base)
    tag = f"B/{policy}"
    print(f"\n===== 走查 B（停录后来帧专条：前挡仅一段 4 帧已封口）去向={policy} =====", flush=True)

    st, health = api.call("GET", "/api/健康")
    check(st == 200 and health.get("状态") == "正常", f"{tag} 服务健康", f"status={st}")
    st, rule = api.call("GET", "/api/环规")
    check(st == 200 and rule.get("stopped_policy") == policy,
          f"{tag} 前置圆盘环规去向={policy}", f"rule={rule}")

    d0 = disk(server.db_path)
    old_segs, old_idx = old_front_book(d0, 1)
    check(len(old_segs) == 1 and old_segs.get(1) == (4, "已封口", "已提交", "2026-12-01T01:04:00Z")
          and old_idx == {1: "已提交"},
          f"{tag} 前置：前挡恰好一段 4 帧已封口、索引已提交、机位停录",
          f"segs={d0.get('segments')} idx={d0.get('index_lines')}")
    cam1_state = next((c["rec_state"] for c in d0["cameras"] if c["id"] == 1), None)
    check(cam1_state == "停录", f"{tag} 前挡机位状态=停录", f"cam1={cam1_state}")

    # —— 断笔专测：第一帧已收下/拒绝、第二帧未处理完时掐断（这里在一笔两帧的链路上截断）——
    cut_before = disk(server.db_path)
    cb_seg = {s["id"]: tuple(s[k] for k in ("frames", "state", "index_state", "sealed_at"))
              for s in cut_before["segments"] if s["camera_id"] == 1}
    cb_idx = {i["segment_id"]: i["state"] for i in cut_before["index_lines"]}
    cb_pend = len([p for p in (cut_before.get("pending") or []) if p["camera_id"] == 1])
    cb_rcpt = len([r for r in (cut_before.get("receipts") or []) if r["camera_id"] == 1])
    cb_sealed = len([s for s in cut_before["segments"] if s["camera_id"] == 1 and s["state"] == "已封口"])
    raw_cut_mid_batch(server.port, 1, frames=2, prefix_len=20)
    cut_after = disk(server.db_path)
    ca_seg = {s["id"]: tuple(s[k] for k in ("frames", "state", "index_state", "sealed_at"))
              for s in cut_after["segments"] if s["camera_id"] == 1}
    ca_idx = {i["segment_id"]: i["state"] for i in cut_after["index_lines"]}
    ca_pend = len([p for p in (cut_after.get("pending") or []) if p["camera_id"] == 1])
    ca_rcpt = len([r for r in (cut_after.get("receipts") or []) if r["camera_id"] == 1])
    ca_sealed = len([s for s in cut_after["segments"] if s["camera_id"] == 1 and s["state"] == "已封口"])
    check((ca_seg, ca_idx, ca_pend, ca_rcpt, ca_sealed)
          == (cb_seg, cb_idx, cb_pend, cb_rcpt, cb_sealed),
          f"{tag} 两帧发送中途掐断：旧段帧数不变、寄存数/封口数/回执都回到这笔之前",
          f"before=({cb_seg},{cb_idx},pend{cb_pend},rcpt{cb_rcpt},seal{cb_sealed}) "
          f"after=({ca_seg},{ca_idx},pend{ca_pend},rcpt{ca_rcpt},seal{ca_sealed})")

    # —— 主走查：停录再送两帧 ——
    for k in (1, 2):
        st, r = api.call("POST", "/api/采集/送帧", {"camera_id": 1})
        if policy == "寄存":
            check(st == 200 and r.get("回执") == "寄存" and r.get("pending_count") == k,
                  f"{tag} 停录第 {k} 帧寄存（第一帧收下/第二帧也按序收下）", f"st={st} r={r}")
        else:
            detail = str(r.get("detail", "")) if isinstance(r, dict) else ""
            check(st == 409 and any(w in detail for w in ("停录", "未在录制", "丢弃")),
                  f"{tag} 丢弃去向：停录第 {k} 帧已拒绝", f"st={st} r={r}")

    d1 = disk(server.db_path)
    s1_after = {s["id"]: tuple(s[k] for k in ("frames", "state", "index_state", "sealed_at"))
                for s in d1["segments"] if s["camera_id"] == 1}
    i1_after = {i["segment_id"]: i["state"] for i in d1["index_lines"]}
    check(s1_after.get(1) == (4, "已封口", "已提交", "2026-12-01T01:04:00Z")
          and i1_after.get(1) == "已提交",
          f"{tag} 两帧之后旧段仍是 4 帧、索引仍已提交（不许加回帧）",
          f"seg={s1_after.get(1)} idx={i1_after.get(1)}")
    check(len([s for s in d1["segments"] if s["camera_id"] == 1]) == 1,
          f"{tag} 停录期间没有为这两帧新增任何片段", f"segments={s1_after}")

    # —— 后挡这段时间仍在录，帧只进后挡 ——
    st, _ = api.call("POST", "/api/机位/2/开录")
    check(st == 200, f"{tag} 后挡开录", f"st={st}")
    for k in (1, 2):
        st, r = api.call("POST", "/api/采集/送帧", {"camera_id": 2})
        check(st == 200 and r.get("frames") == k, f"{tag} 后挡第 {k} 帧进后挡", f"st={st} r={r}")
    smap = seg_map(api)
    rear = [s for s in smap.values() if s["camera_id"] == 2]
    front = [s for s in smap.values() if s["camera_id"] == 1]
    check(len(rear) == 1 and rear[0]["frames"] == 2 and rear[0]["state"] == "写入中",
          f"{tag} 后挡两帧只出现在后挡段", f"rear={rear}")
    check(all(s["id"] == 1 or s["camera_id"] != 2 for s in front) and len(front) == 1,
          f"{tag} 前挡此时仍只有旧段（后挡帧没串进前挡）", f"front={front}")

    # —— 开录，再送一帧新的；新段包不包括停录两帧，必须与去向相反 ——
    st, _ = api.call("POST", "/api/机位/1/开录")
    check(st == 200, f"{tag} 前挡开录", f"st={st}")
    expected = 3 if policy == "寄存" else 1
    st, newr = api.call("POST", "/api/采集/送帧", {"camera_id": 1})
    observed_b = newr.get("frames") if isinstance(newr, dict) else None
    check(st == 200 and isinstance(newr, dict) and newr.get("frames") == expected
          and newr.get("state") == "写入中",
          f"{tag} 开录后一帧：新段帧数={expected}（寄存=含停录两帧；丢弃=只有开录后这一帧），实测={observed_b}",
          f"st={st} newr={newr}")
    check(isinstance(newr, dict) and newr.get("回执") == "入段",
          f"{tag} 新帧回执带统一『回执=入段』标记", f"newr={newr}")
    new_id = newr.get("id")
    check(new_id != 1, f"{tag} 新段不是旧封口段（旧段没有被加回帧）", f"new_id={new_id}")

    d2 = disk(server.db_path)
    old_now = {s["id"]: tuple(s[k] for k in ("frames", "state", "index_state"))
               for s in d2["segments"] if s["id"] == 1}
    check(old_now.get(1) == (4, "已封口", "已提交"),
          f"{tag} 新段写完后旧段仍是 4 帧已提交", f"old={old_now}")

    # —— 没有先停录就开录送帧：第一帧仍按原来的路开新段 ——
    st, cam3 = api.call("POST", "/api/机位", {"name": "直通机", "mount": "侧向"})
    cid3 = cam3.get("id")
    check(st == 200 and cid3, f"{tag} 登记直通机（出生即停录，直接开录，不先走停录剧本）", f"{st} {cam3}")
    st, _ = api.call("POST", f"/api/机位/{cid3}/开录")
    st, first = api.call("POST", "/api/采集/送帧", {"camera_id": cid3})
    check(st == 200 and isinstance(first, dict) and first.get("seq") == 1
          and first.get("slot_no") == 0 and first.get("frames") == 1
          and first.get("state") == "写入中" and first.get("index_state") == "未提交",
          f"{tag} 无寄存时开录后第一帧仍按原路开新段（seq1/槽0/1帧/写入中/未提交）",
          f"st={st} first={first}")
    d3 = disk(server.db_path)
    idx_for_first = [i for i in d3["index_lines"] if i["segment_id"] == first.get("id")]
    check(any(i["state"] == "未提交" for i in idx_for_first),
          f"{tag} 原路新段的索引行是未提交", f"idx={idx_for_first}")

    # —— 进程拉起后旧段索引仍是已提交，全部结果还在 ——
    server.restart()
    api = Api(server.base)
    st, health = api.call("GET", "/api/健康")
    check(st == 200, f"{tag} 进程拉起健康", f"st={st}")
    d4 = disk(server.db_path)
    seg1 = next((s for s in d4["segments"] if s["id"] == 1), None)
    idx1 = next((i for i in d4["index_lines"] if i["segment_id"] == 1), None)
    check(seg1 is not None and seg1["frames"] == 4 and seg1["state"] == "已封口"
          and seg1["index_state"] == "已提交" and idx1 is not None and idx1["state"] == "已提交",
          f"{tag} 重启后旧段 4 帧、索引仍已提交", f"seg1={seg1} idx1={idx1}")
    smap = seg_map(api)
    new_after = smap.get(new_id)
    check(new_after is not None and new_after["frames"] == expected,
          f"{tag} 重启后走查 B 新段帧数={expected} 保持", f"new_after={new_after}")
    rear_after = [s for s in smap.values() if s["camera_id"] == 2]
    direct_after = [s for s in smap.values() if s["camera_id"] == cid3]
    check(len(rear_after) == 1 and rear_after[0]["frames"] == 2
          and len(direct_after) == 1 and direct_after[0]["frames"] == 1,
          f"{tag} 重启后后挡段(2帧)与直通机新段(1帧)都在",
          f"rear={rear_after} direct={direct_after}")
    rcpts = receipts_of(api, 1)
    check(rcpts is not None and len(rcpts) >= 2, f"{tag} 重启后采集回执仍可查", f"count={None if rcpts is None else len(rcpts)}")

    return {"new_frames": observed_b, "new_seg_id": new_id}


# ---------------------------------------------------------------- 主流程

def main() -> int:
    parser = argparse.ArgumentParser(description="环录匣停录来帧寄存/丢弃双去向走查脚本")
    parser.add_argument("--policy", choices=["both", "丢弃", "寄存"], default="both")
    parser.add_argument("--backend-dir", default=str(DEFAULT_BACKEND))
    parser.add_argument("--run-root", default=str(RUN_ROOT))
    args = parser.parse_args()

    run_root = Path(args.run_root)
    run_root.mkdir(parents=True, exist_ok=True)
    backend_dir = Path(args.backend_dir).resolve()
    policies = POLICIES if args.policy == "both" else [args.policy]

    print(f"环录匣 · 停录来帧走查（寄存脚本）", flush=True)
    print(f"后端目录: {backend_dir}", flush=True)
    print(f"运行目录: {run_root}", flush=True)
    print(f"本次去向: {policies}", flush=True)
    print(f"Python: {sys.executable}", flush=True)

    measured: dict[str, dict] = {}
    for policy in policies:
        measured[policy] = {}
        run_dir = run_root / f"run-{time.strftime('%Y%m%d-%H%M%S')}-{policy}"
        run_dir.mkdir(parents=True, exist_ok=True)

        server_a = Server(f"A-{policy}", run_dir / "disk-A" / "reelring.db", backend_dir)
        try:
            server_a.start()
            measured[policy]["A"] = walkthrough_a(policy, server_a)
        except Exception as e:
            traceback.print_exc()
            check(False, f"A/{policy} 走查异常中断", f"{type(e).__name__}: {e}")
            try:
                print(server_a._tail_log(), flush=True)
            except Exception:
                pass
        finally:
            server_a.stop()

        db_b = run_dir / "disk-B" / "reelring.db"
        try:
            build_s2_fixture(db_b, policy, backend_dir)
            server_b = Server(f"B-{policy}", db_b, backend_dir)
            try:
                server_b.start()
                measured[policy]["B"] = walkthrough_b(policy, server_b)
            finally:
                server_b.stop()
        except Exception as e:
            traceback.print_exc()
            check(False, f"B/{policy} 走查异常中断", f"{type(e).__name__}: {e}")

    # —— 双去向必须相反：同一剧本，丢弃新段只算开录后 1 帧；寄存新段吃下停录两帧=3 帧 ——
    if args.policy == "both" and "丢弃" in measured and "寄存" in measured:
        print("\n===== 反向性总核对（同一剧本两种去向，结果必须相反） =====", flush=True)
        for env in ("A", "B"):
            fd = measured["丢弃"].get(env, {}).get("new_frames")
            cd = measured["寄存"].get(env, {}).get("new_frames")
            check(fd == 1 and cd == 3 and (cd or 0) - (fd or 0) == 2,
                  f"走查 {env}：丢弃新段={fd} 帧（仅开录后新帧），寄存新段={cd} 帧（含停录两帧），相反且差 2",
                  f"measured={measured}")

    failed = [c for c in CHECKS if not c[1]]
    print("\n==================================================", flush=True)
    print(f"断言合计 {len(CHECKS)} 条：PASS {len(CHECKS) - len(failed)}，FAIL {len(failed)}，SKIP {len(SKIPS)}",
          flush=True)
    if failed:
        print("失败条目：", flush=True)
        for name, _, detail in failed:
            print(f"  - {name} {('｜' + detail) if detail else ''}", flush=True)
    report = {
        "at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "policies": policies,
        "backend_dir": str(backend_dir),
        "total": len(CHECKS),
        "passed": len(CHECKS) - len(failed),
        "failed": len(failed),
        "skipped": len(SKIPS),
        "failures": [{"name": n, "detail": d} for n, _, d in failed],
        "measured": measured,
    }
    (run_root / "latest-report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"报告已写: {run_root / 'latest-report.json'}", flush=True)
    print("结论: " + ("全部通过 ✅ —— 停录来帧去向与所听一致，旧段索引未被改写。" if not failed
                      else "存在失败 ❌ —— 脚本先在现采集回执上失败；改实现到与所听去向一致后重跑本脚本。"),
          flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
