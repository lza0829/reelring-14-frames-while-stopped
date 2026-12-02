from __future__ import annotations
import os
from pathlib import Path

PROJECT_NAME = "环录匣"
DB_PATH = Path(os.environ.get("REELRING_DB", str(Path(__file__).resolve().parents[2] / "data" / "reelring.db")))
DB_PATH.parent.mkdir(parents=True, exist_ok=True)

# 停录期间采集仍送来的帧只有两种去向：
#   丢弃 —— 停录送帧被拒绝，不写片段、不进寄存（旧行为）；
#   寄存 —— 寄存在本机位名下，下次开录的第一段按寄来顺序先吃掉寄存。
# 环规表 ring_rules.stopped_policy 是运行时权威配置；这个环境变量只作默认/测试隔离用。
STOPPED_POLICIES = ("丢弃", "寄存")
STOPPED_POLICY = os.environ.get("REELRING_STOPPED_POLICY", "丢弃")
if STOPPED_POLICY not in STOPPED_POLICIES:
    STOPPED_POLICY = "丢弃"
