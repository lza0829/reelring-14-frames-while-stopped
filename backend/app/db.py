from __future__ import annotations
import sqlite3
from contextlib import contextmanager
from app.config import DB_PATH


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


@contextmanager
def db():
    conn = connect()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS cameras (
          id INTEGER PRIMARY KEY,
          name TEXT NOT NULL,
          mount TEXT NOT NULL,
          rec_state TEXT NOT NULL DEFAULT '停录'
        );
        CREATE TABLE IF NOT EXISTS media_cards (
          id INTEGER PRIMARY KEY,
          camera_id INTEGER NOT NULL UNIQUE,
          label TEXT NOT NULL,
          slot_count INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS segments (
          id INTEGER PRIMARY KEY,
          camera_id INTEGER NOT NULL,
          slot_no INTEGER NOT NULL,
          seq INTEGER NOT NULL,
          state TEXT NOT NULL,
          frames INTEGER NOT NULL DEFAULT 0,
          index_state TEXT NOT NULL,
          opened_at TEXT,
          sealed_at TEXT
        );
        CREATE TABLE IF NOT EXISTS index_lines (
          id INTEGER PRIMARY KEY,
          segment_id INTEGER NOT NULL,
          state TEXT NOT NULL,
          at TEXT
        );
        CREATE TABLE IF NOT EXISTS power_cuts (
          id INTEGER PRIMARY KEY,
          camera_id INTEGER NOT NULL,
          segment_id INTEGER,
          result TEXT NOT NULL,
          at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS ring_rules (
          id INTEGER PRIMARY KEY,
          frames_per_seg INTEGER NOT NULL,
          full_policy TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS ingest_batches (
          id INTEGER PRIMARY KEY,
          camera_id INTEGER NOT NULL,
          channel TEXT NOT NULL,
          fate TEXT NOT NULL,
          frame_count INTEGER NOT NULL DEFAULT 0,
          state TEXT NOT NULL,
          at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS frame_receipts (
          id INTEGER PRIMARY KEY,
          batch_id INTEGER,
          camera_id INTEGER NOT NULL,
          ordinal INTEGER NOT NULL DEFAULT 1,
          at TEXT NOT NULL,
          outcome TEXT NOT NULL,
          reason TEXT,
          policy TEXT,
          segment_id INTEGER,
          frames_after INTEGER,
          pending_after INTEGER,
          detail TEXT
        );
        CREATE TABLE IF NOT EXISTS pending_frames (
          id INTEGER PRIMARY KEY,
          camera_id INTEGER NOT NULL,
          batch_id INTEGER,
          ordinal INTEGER NOT NULL,
          state TEXT NOT NULL DEFAULT '寄存',
          segment_id INTEGER,
          created_at TEXT NOT NULL,
          finalized_at TEXT,
          consumed_at TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_pending_cam_state
          ON pending_frames(camera_id, state, id);
        CREATE INDEX IF NOT EXISTS idx_receipts_cam
          ON frame_receipts(camera_id, id);
        CREATE INDEX IF NOT EXISTS idx_batches_cam
          ON ingest_batches(camera_id, id);
        """
    )
    # 旧圆盘平滑加列：停录来帧去向（丢弃/寄存）。默认丢弃，保持升级前的拒绝行为。
    rule_cols = {r[1] for r in conn.execute("PRAGMA table_info(ring_rules)").fetchall()}
    if "stopped_policy" not in rule_cols:
        conn.execute(
            "ALTER TABLE ring_rules ADD COLUMN stopped_policy TEXT NOT NULL DEFAULT '丢弃'"
        )
