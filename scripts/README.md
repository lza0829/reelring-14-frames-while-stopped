# 寄存脚本 —— 停录期间来帧的双去向走查与验收

`寄存脚本.py` 是环录匣（reelring）这张单子的**验收脚本**，不是离线信箱：
它拉起真实的 uvicorn/FastAPI 进程、走页面同一条 HTTP 路、直接读圆盘上的 SQLite、
用裸 socket 模拟断笔、再杀掉并重新拉起进程核对持久化。所有断言都打在真实进程、
真实 HTTP 回执和真实圆盘文件上。

## 一句话剧本

机位已**停录**，采集仍在送帧。停录期间的帧只有两种去向（环规里可切，脚本两种各跑一遍，
且结果必须**相反**）：

| 去向 | 停录送帧的回执 | 账上 | 再开录 + 送 1 新帧后，新段帧数 |
| --- | --- | --- | --- |
| **丢弃** | HTTP 409，`detail` 含「停录/丢弃」，并落一条 `拒绝` 采集回执 | 不写片段、不寄存、不留帧账（只留拒绝凭证） | **1**（只从开录后的新帧算起） |
| **寄存** | HTTP 200，顶层 `回执="寄存"`，`pending_count` 按 1、2 累加 | 进 `pending_frames` 本机位有序队列，**不产生写入中段** | **3**（开录第一段按序吃掉停录 2 帧 + 新帧 1 帧） |

反向性总核对是脚本的压轴断言：同一剧本 A（随仓种子：前挡两段 4 帧封口）和
B（专条夹具：前挡恰好一段 4 帧封口、索引已提交）都必须满足
`丢弃 new_frames == 1` 且 `寄存 new_frames == 3`。

## 四条不变量与脚本里的对应检查

1. **新段从哪一笔算起**
   - 丢弃：`walkthrough_a` / `walkthrough_b` 的「开录后再送一帧：新段帧数=1」；
     并断言无寄存时开录后第一帧仍按原路开新段（`seq=1 / slot_no=0 / frames=1 / 写入中 / 未提交`，
     见 B 的「直通机」一组检查）。
   - 寄存：开录即 `drain_pending`，断言开录后第一段是**新段**（A 种子下 `seq=3 / slot_no=2`）
     且先装寄存两帧（`frames=2`），再收开录后的新帧 → `frames=3`、`回执="入段"`、`index_state="未提交"`。
2. **寄存不改旧段索引**
   - 每个阶段都用 `old_front_book(disk)` 对已封口旧段做指纹（`(frames, state, index_state, sealed_at)`）
     加索引行状态的逐字段比对：停录两帧后、主剧本结束时、进程重启后三次必须与前置完全相等；
     B 夹具还精确断言旧段 `id=1` 始终是 `(4, 已封口, 已提交, 2026-12-01T01:04:00Z)`。
   - 断言「停录期间前挡无 `写入中` 段」「寄存帧没有变成一段写入中」「新段是新 id，不是旧封口段」。
3. **后挡的帧不进前挡**
   - A：后挡先开录送 2 帧，断言后挡只有唯一新段 `frames=2`；前挡旧段指纹不变；
     圆盘上没有任何 `camera_id=2` 的寄存行；终检后挡段始终 2 帧。
   - B：前挡停录期间后挡开录送 2 帧，断言后挡段 2 帧 `写入中`、前挡此时仍只有旧段 id=1；
     重启后两边段都在、帧数不变。
4. **中途断开回到这笔之前**
   - `raw_cut_mid_batch()`：裸 TCP 发请求行 + 头 + **半截 JSON 体**，声明的 `Content-Length`
     比实发长，随后 `SO_LINGER` 发 RST 关闭。服务端永远收不齐这笔，FastAPI 不会进端点，
     处理函数的事务也不会提交。
   - A 在一台新登记机位上发「刚好门槛 4 帧」的一笔并截断，比对断前/断后的
     `segments` 行、`pending_frames` 行、`frame_receipts` 条数完全相等。
   - B 在预置旧段 id=1 的前挡上截断一笔 2 帧（第一帧量的前缀已发出、第二帧未完成），
     元组级比对 `(segments 指纹, index_lines, 寄存数, 回执数, 封口数)` 五项全等。
   - 配套的原子性设计：`POST /api/采集/送批` 整笔在**一个** `db()` 事务里完成
     （批次 + 每帧回执 + 寄存/入段），服务层任一帧异常即整笔回滚。

另有两条持久化检查：每个走查结尾 `Server.restart()`（SIGTERM 优雅关停 → 重新拉起同一圆盘），
断言机位状态、旧段已提交索引、新段帧数、后挡段、回执条数、寄存→已吃的 `segment_id` 关系全部还在。

## 红 → 绿证据

- `evidence/01-red-on-current-receipts.log` —— **先在现采集回执上失败**的原始红跑：
  旧后端没有 `stopped_policy`、没有回执/寄存/送批端点，`断言合计 135 条：PASS 102，FAIL 33，SKIP 1`，
  反向性测得两种去向新段都是 1 帧（旧代码根本没有寄存）。该日志保留不动，作为脚本先失败的证据。
- `evidence/02-green.log` + `evidence/02-green-report.json` —— 实现双去向后按同一脚本重跑：
  **`断言合计 135 条：PASS 135，FAIL 0，SKIP 1`，退出码 0**；
  反向性 A/B 均为 `丢弃=1 / 寄存=3`。唯一 SKIP 是「门槛足帧封口走查（仅寄存去向）」在丢弃轮的合理跳过。

复跑：

```bash
# 1) 准备后端运行环境（系统 Python 没装依赖时）
python3 -m venv /tmp/reelring-venv
/tmp/reelring-venv/bin/pip install -r backend/requirements.txt

# 2) 从仓库根目录跑（两种去向 × A/B 两套圆盘，含重启与断笔，约 1~2 分钟）
/tmp/reelring-venv/bin/python scripts/寄存脚本.py --policy both \
  2>&1 | tee scripts/evidence/03-rerun.log

# 也可以单跑一种去向 / 指定后端目录 / 指定运行根
/tmp/reelring-venv/bin/python scripts/寄存脚本.py --policy 寄存
/tmp/reelring-venv/bin/python scripts/寄存脚本.py --policy 丢弃 --backend-dir /workspace/backend
```

- 脚本只用 Python 标准库（`urllib`/`sqlite3`/`socket`/`subprocess`…），
  被拉起的服务用**同一个解释器**的 `-m uvicorn app.main:app`，所以 venv 里装好
  `backend/requirements.txt` 即可，不需要 Docker、不需要系统级安装。
- 每次运行在 `/tmp/reelring-script-runs/run-<时间戳>-<去向>/` 下建独立圆盘
  （`disk-A/reelring.db` 为随仓种子的全新库；`disk-B/reelring.db` 由后端自己的
  `init_schema` 建表后灌入 S2 夹具），服务日志在 `/tmp/reelring-script-runs/server-<tag>.log`，
  汇总报告写 `/tmp/reelring-script-runs/latest-report.json`。可用 `--run-root` 改位置。
- 退出码：全部通过 0，有失败 1（可接 CI）。

## 后端为双去向新增的表面

**配置 / 环规（运行时权威）**

- `ring_rules.stopped_policy TEXT NOT NULL DEFAULT '丢弃'`：旧圆盘启动时由
  `init_schema` 的 `PRAGMA table_info` 守卫式 `ALTER TABLE` 平滑加列，默认丢弃 = 升级前行为。
- `POST /api/环规` 的 `RuleIn` 新增可选 `stopped_policy`，只接受 `丢弃|寄存`（否则 400）；
  `GET /api/环规` 原样返回该列。
- 环境变量 `REELRING_STOPPED_POLICY=丢弃|寄存` 仅作默认/测试隔离兜底；环规表的值优先。
  脚本的 A 环境靠 POST 切、B 夹具直接把去向写进圆盘，两条路都覆盖。

**新表（都在 `backend/app/db.py` 的 `init_schema`）**

- `ingest_batches`：一笔（页面单帧 / 采集批次）的批次账：通道、命运
  （`录制入段 / 停录寄存 / 停录丢弃`）、帧数、状态、时间。
- `frame_receipts`：**采集回执**，每帧一条：`outcome ∈ 入段|寄存|拒绝`、
  `policy`、`ordinal`（笔内序/寄存序）、`segment_id`、`frames_after`、
  `pending_after`、`reason/detail`。拒绝回执由路由在服务层回滚后**另开事务**落账，
  保证 409 响应与拒绝凭证同时成立。
- `pending_frames`：机位名下的有序寄存队列：`ordinal`（机位全局单调）、
  `state ∈ 寄存|已吃|回滚`、`batch_id`、`segment_id`（消化 provenance）、
  `created_at/consumed_at`。

**新端点**

- `POST /api/采集/送批 {camera_id, frames(1..64)}`：整笔原子；停录+寄存返回
  `{fate:"停录寄存", pending_count_after, receipts:[...]}`；停录+丢弃返回整笔拒绝回执；
  录制中顺序入段并可跨门槛自动封口/开新段。
- `GET /api/采集/回执?camera_id=`：回执账（新到旧，带 `camera_name`）。
- `GET /api/寄存?camera_id=`：寄存台账 `{policy, pending_count, pending:[...按序], consumed_count}`。
- `GET /api/环面?camera_id=` 与 `GET /api/卡面` 增加 `pending_count/pending`。

**关键服务语义（`backend/app/services/ring.py`）**

- `push_frame`（页面单帧路）：录制中走原 `open_segment → 无则 _create_segment → _append_frame`
  （门槛 4 帧恰好封口、索引 `未提交→已提交` 的 SQL 与旧实现一致），返回行上附加
  `回执="入段"`；停录+丢弃抛 `StoppedFrameRejected`（路由补拒绝回执后转 409）；
  停录+寄存走 `_deposit_frame`，返回 `回执="寄存"` 与累计 `pending_count`。
- `start_rec`（开录）：先翻 `rec_state='录制中'`，再 `drain_pending` —— 把有效寄存行
  按 `id` 顺序逐帧走同一条门槛/封口逻辑吃进**开录后的新段**（不并入按下停录瞬间可能留下的
  `写入中` 半截段，本单不改那个瞬间的行为）；够门槛即产生 `已封口/已提交` 段并继续开下一段，
  寄存行标记 `已吃` 并指向段 id。返回体带 `drained` 明细。
- `stop_rec` 仍只翻机位状态；只有 `/api/掉电` 把在写段变 `空洞`（与原行为一致）。

## 页面（前端）

环规页（`frontend/src/pages/Rules.jsx`）新增「停录来帧去向」开关与语义说明；
采集页（`Ingest.jsx`）支持送入一帧 / 一笔两帧 / 一笔满门槛 4 帧，按回执渲染
`入段/寄存/拒绝` 三种凭证、本笔逐帧小表、本机位寄存队列与最近 30 条采集回执；
环面页显示去向规则与名下寄存数（`开录先吃` 标记）；卡面页新增「寄存」列。

本地页面走查（后端 + 前端真实联调，已用代理冒烟验证 10/10 通过）：

```bash
# 终端 1：真实后端（默认圆盘 backend/../data/reelring.db，可用 REELRING_DB 指到临时盘）
cd /workspace/backend
/tmp/reelring-venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 终端 2：前端（vite.config.js 已把 /api 代理到 127.0.0.1:8000，可用 REELRING_API_TARGET 覆盖）
cd /workspace/frontend
npm install --cache /tmp/npm-cache-reelring   # 若本机 ~/.npm 缓存有 root 属主文件
npm run dev        # http://localhost:5173
# 或 npm run build && npm run preview          # http://localhost:4173
```

容器拓扑仍是 `docker-compose.yml`（api:12600 + web/nginx:7600，nginx 反代 `/api/`），
本次改动不影响该部署路径。

## 目录里还有什么

- `寄存脚本.py` —— 验收脚本本体（可执行，`--help` 见参数）。
- `evidence/01-red-on-current-receipts.log` —— 红跑证据（旧实现，33 fail）。
- `evidence/02-green.log` / `02-green-report.json` —— 绿跑证据（135/135）。
