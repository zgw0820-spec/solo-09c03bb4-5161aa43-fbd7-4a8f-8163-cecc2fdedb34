# 同单并发回执唯一性 / 跳号旧库重启 修复报告（2026-12-08）

- 目标端点：`POST /api/tickets`（`collector/app/main.py`）
- 交付形态：Docker Compose（`docker-compose.yml`，SQLite WAL bind 卷 `./data`，回执格式 `R{UTCYYYYMMDD}-{seq:06d}` 不变）
- 验收环境：本沙箱无 Docker 守护进程，使用 `/workspace/.venv`（FastAPI 0.165 / Uvicorn 0.56 / Python 3.11）对**同一套应用代码**做真实 HTTP 试跑；Docker 编排脚本已通过 YAML/bash 语法核对，待有 Docker 环境执行 `bash scripts/compose_verify.sh` 复现。

## 1. 缺陷与根因（修复前实测，证据 `artifacts/before-fix-probe.json`）

1. **同单并发拿到不同回执号、签发日志两条**：24 路 Barrier 齐发同一新单，24 个响应均 200，响应回执号却出现 `R20261208-000008` 与 `R20261208-000009`（后者属于库内另一张旧单）；库中该单仅 1 条回执，`drill_events` 却有 2 条 `receipt_issued`。
   - 根因：旧路径“入口查回执 → 归档 → 调试管道 → 各线程自增内存序号 → `INSERT OR IGNORE` → 用请求局部号拼响应”是跨锁的 check-then-act；落败插入被唯一约束静默忽略，响应仍回未入库的尝试号并写幻影日志。
2. **跳号旧库重启后新单归档成功却 500**：样例库回执后缀 `{1,2,3,5,7,9}`（缺口 4/6/8，COUNT=6）。旧代码以 `COUNT(*)` 初始化序号=6，新单分到 7 → `R…000007` 撞旧回执主键 → `INSERT OR IGNORE` 丢弃 → 取回 `None` → `r["wait_ms"]` 抛 `TypeError` → 500（tickets 已归档）。
3. **回执已入库未送达**：顺序重报旧单本来就能经入口 `get_receipt` 返回原号；本次把该保证并入原子 find-or-create，使并发/重启/竞争所有路径统一。

## 2. 修复要点

- `storage.py`：序号高水位改为**库内回执号数字后缀 MAX**（不再用 COUNT），分配时逐号查占用、撞号递增；新增 `get_or_create_receipt()` 在全局锁+单连接内原子完成“查已有→分配→插入→提交”，`IntegrityError` 回滚重查/换号，返回 `(row, created)`；移除 `INSERT OR IGNORE` 吞错；新增序号对账与签发日志计数。
- `main.py`：受理顺序不变（归档 → 调试管道阻塞点 → 原子签发）；响应回执号**只取库内回执行**；仅 `created=True` 写一条 `receipt_issued`；响应新增 `issued_now`。
- 新增 `app/concurrency.py` 与 `POST /api/drill/concurrent-same-ticket`、`GET /api/receipts/sequence`、`GET /api/drill/legacy-manifest`；`dashboard.html` 新增并发对照面板与跳号旧库对账卡（原有卡单/恢复演练 UI 与 API 不变）。
- 交付样例与脚本：`scripts/seed_legacy_db.py`（生成 `data/archive.db` 跳号样例 + manifest，已随工作区 `data/` 附带）、`scripts/verify_fix.py`（first/post-restart 两轮 25 项检查）、`scripts/compose_verify.sh`（Docker 主路径，含 `docker compose kill -s KILL collector` 强制重启）、`scripts/native_verify_fix.sh`（本机等价）。

## 3. 实测结果

### 3.1 修复验收（`scripts/native_verify_fix.sh`，全部真实 HTTP + 直读 SQLite）

- 第一轮 **13/13 PASS**（`verify-fix-20261208-204538-first.json`）：
  - 跳号库 `max_seq=9 next_seq=10 gaps=[4,6,8]`；首张新单精确取得 `R20261208-000010`（不撞号、200、issued_now），重报回同号；签发日志 1 条。
  - 未送达旧单 `WB-LEGACY-UNDELIVERED-01` 重报回原号 `R20261208-000009`，库内仍 1 回执/1 日志。
  - 24 路并发同单：24/24 200（墙钟 48.1 ms），响应号唯一 `R20261208-000011`=库号，issued_now 仅 1、23 路幂等，tickets/receipts/日志均为 1。
  - 网页并发端点 16 路：6 项 verdict 全 true（库号 `R…000012`）。
- 强制 `kill -9` 重启（PID 355→431）后第二轮 **12/12 PASS**（`verify-fix-20261208-204541-post-restart.json`）：
  - 首轮全部单号 `…000009/10/11/12` 重启后续报均回原号，行数与日志数不增；
  - 重启后 24 路并发 → 唯一 `R…000013`（签发一次）；重启后全新单 → `R…000014` 未占用。
- 最终 v1.1.0 代码隔离冒烟 9/9 PASS（页面新面板与修复后 JS 由服务实际返回，`node --check` 通过；8 路端点全绿，首新单续号 `…000010`）。

### 3.2 原有卡单/在线恢复回归（`scripts/native_run.sh`）

**11/11 PASS，退出码 0**（`drill-report-20261208-204929.md` / `drill-result-20261208-204929.json`）：
管道 6.84 s 写满（4068/4096 B）；strace 81 次 write、24 次长阻塞/EPIPE、最大 8.586 s，元凶 inode 与调试管道一致；网页停用冻结 24 张积压，72 ms（观测 368.7 ms）由同一 PID 630 补回；重报 `WB20261208-WB01-000083` 回原回执 `R20261208-000063`、归档 1→1、report_count 1→2；直接交叉重报 duplicate=true 同号；重新启用 gen2 新 inode 恢复消费并继续受理（归档 127→146）。

### 3.3 核对

- `py_compile` 全部 app 模块与脚本通过；dashboard 内联 JS `node --check` 通过；`bash -n` 两个编排脚本通过；`docker-compose.yml` YAML 解析通过。
- 工作区 `data/archive.db` 已重置为干净跳号样例（32 KB，checkpoint，无 WAL 残留），`data/legacy-sample-manifest.json` 给出对账基准。

## 4. 余项

- 本环境无 Docker 守护进程，Compose 镜像构建/编排与容器内 strace 未实跑；需在 Docker 环境执行 `bash scripts/compose_verify.sh` 做最终确认（脚本会自动完成播种、两轮验收与 SIGKILL 重启）。
- 幂等键为 ticket_no；同号不同载荷仍以首张回执为准（符合“原样重报”场景）；多 worker/多副本部署的序号竞争已由唯一约束+重试兜底，但并发面板按单实例设计，多副本需另行压测。
- 生产级异步调试通道（带界队列/背压）仍是既有工程化建议，本次未改变卡单演练机理。
- 未提交 git commit（按约定等待明确要求）。
