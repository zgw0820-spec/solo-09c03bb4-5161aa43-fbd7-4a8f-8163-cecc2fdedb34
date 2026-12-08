# 过磅采集 · 调试管道卡单排障演练（FastAPI + Docker Compose）

> 场景：过磅单已经归档，但调试采集器暂停读取后，模拟地磅收不到回执。
> 本项目用一套可复现的演练把故障机理、strace 取证、网页在线修复、原进程补积压、
> 重报幂等去重、恢复后重新启用调试输出完整做了出来，并附带**真实试跑报告与 strace 原始记录**。

- 排障页：FastAPI 单页控制台（`http://localhost:8000/`），可在线暂停读端、抓取 strace、
  **一键停用/重新启用调试输出**、触发重报原单，并对照切换前后的 PID、回执单号、归档条数与补齐耗时。
- **2026-12-08 幂等修复（见第 11 节）**：`POST /api/tickets` 已修复“同一张单并发报送拿到
  不同回执号 / 跳号旧库重启后新单归档成功却 500 / 签发日志重复”三类问题——同单重报（含并发、
  重启后续报）一律返回 SQLite 中唯一的原回执，`receipt_issued` 每单只记一次；序号按库内回执号
  最大后缀续号，跳号旧库也不撞号。网页新增“同单并发报送”面板可一键 N 路齐发并逐路对照库中
  回执；`scripts/seed_legacy_db.py` 附带确定性跳号旧库样例，`scripts/compose_verify.sh`
  用 Docker Compose 完成“播种→启动→并发验收→SIGKILL 强制重启→重启续报验收”。
- 模拟地磅：持续以约 6 单/秒、24 并发线程报送含 `ticket_no` + `weight_kg` 的过磅单，
  自带控制口可由它本人重报指定原单（走真实 HTTP 链路）。
- 演练编排：`docker-compose.yml` 三个服务 `collector` / `scale` / `drill(profile)`；
  也提供本机无 Docker 的 `scripts/native_run.sh`（同一套代码 + 用户态 strace 包装）。

---

## 1. 故障机理（为什么“单已归档、回执却没了”）

采集器受理每张过磅单的顺序被刻意固定为：

```
POST /api/tickets
  ├─ 1) SQLite 归档 tickets（ticket_no 主键，幂等）
  ├─ 2) 向“本地调试管道”同步写一行 DBG 调试记录   ← 阻塞点
  └─ 3) 生成并落库 receipts，HTTP 返回回执给地磅
```

调试管道是采集器进程内一条真实的 Unix `pipe()`，写端在请求线程，读端是专用读线程，
读出来追加到 `data/debug-pipe.log`。演练把管道容量用 `F_SETPIPE_SZ` 压到最小页 **4096 字节**。

1. 网页/API“暂停调试读端”后，读线程停止 `read`（读端 fd 保持打开），调试行只进不出；
2. 约 20~50 行（约 7 秒）后管道写满，之后每个请求线程的 `os.write()` 同步阻塞在内核里；
3. 因为阻塞发生在“归档之后、回执之前”，现象正是：
   **`tickets` 归档条数持续上涨，`receipts` 与地磅收到的回执全部停滞**；
4. `strace -f -tt -T -yy` 实测到工作线程停在
   `write(7<pipe:[1348129649]>, "DBG ... ticket=WB...", 113 <unfinished ...>)`，
   恢复时续行为 `<... write resumed>) = -1 EPIPE (Broken pipe) <8.5s>`，
   且 `/proc/<pid>/fd` 映射显示 `6/7 -> pipe:[同一 inode]` —— 拖住回执的就是这条调试管道；
5. 网页点“停用调试输出”：置开关 `enabled=False`，并**关闭管道读端 fd**。
   内核立即把所有阻塞写唤醒为 `EPIPE`；调试写异常被受理层吞掉（调试永远不能拖死回执），
   **同一个 PID 的原进程**在约百毫秒内补回全部 24 张积压回执，并继续受理新单；
   此时调试读端始终处于暂停状态、进程没有重启；
6. 重报卡单原单：`tickets.ticket_no` 主键保证该单号始终只有 1 行，`report_count+1`，
   并幂等返回原回执单号；
7. 全部恢复后点“重新启用调试输出”：建立**全新管道（新 inode/新读线程）**，调试流恢复。

> 实现中还修掉了一个真实的线程池饥饿陷阱：受理路径若用 `async def + asyncio.to_thread`，
> 在 8 核机器上 asyncio 默认执行器只有 12 个线程，全部被管道阻塞写占满后，
> 停用接口自己的 `to_thread(close)` 会排队等死锁。最终受理与控制端点都改为 FastAPI
> 同步端点（AnyIO 线程池，启动时把上限提到 256），关键关闭动作一定能拿到线程。

---

## 2. 架构与组件

```
                         Docker Compose 网络
┌──────────────────────┐   POST /api/tickets (单号+重量)   ┌─────────────────────────────┐
│  scale (模拟地磅)     │ ───────────────────────────────▶ │  collector (FastAPI)          │
│  scale/scale_sim.py   │                                  │  collector/app/main.py       │
│  · 6 单/s, 24 并发    │ ◀─────────────────────────────── │  · 排障页 GET /              │
│  · 事件 JSONL         │        回执 receipt_no           │  · 受理: 归档→调试管→回执     │
│  · 控制口 :8081       │   POST /control/replay (本机)    │  · /api/debug/* 在线开关      │
│    (触发真实重报)      │ ◀────────────────────────────── │  · /api/drill/* 演练/对照     │
└──────────┬───────────┘                                  │  · SQLite: archive.db        │
           │ 共享卷 ./data                                 │  · DebugPipeManager (pipe)   │
           ▼                                               │  · strace 采集/解析           │
   data/scale-events.jsonl                                └──────────────┬──────────────┘
                                                                          │ 共享卷 ./data
                                                          data/archive.db, data/traces/*.log
                                                          data/debug-pipe.log
┌──────────────────────┐
│ drill (profile=drill) │  一次性驱动器 scripts/run_drill.py：
│  scripts/run_drill.py │  重置→暂停→等写满→strace→网页停用→等补齐
│                       │  →地磅重报原单→交叉直报→重新启用→出报告
└──────────────────────┘
```

| 组件 | 说明 |
|---|---|
| `collector` | FastAPI + uvicorn，端口 `8000`；镜像内已装 `strace`；compose 授予 `SYS_PTRACE` 以便网页触发 `strace -p 1` |
| `scale` | 与 collector 共用同一镜像、不同 `command`；模拟地磅，控制口 `8081` 映射到宿主便于手工触发重报 |
| `drill` | `profiles: ["drill"]`，不会随 `docker compose up` 启动；运行端到端演练并把报告写到 `./reports` |
| 卷 | `./data`（SQLite、地磅事件、调试日志、strace）、`./reports`（报告与原始证据） |

---

## 3. 目录结构

```
.
├── docker-compose.yml          # 三服务编排（collector / scale / drill profile）
├── requirements.txt            # fastapi + uvicorn（演练脚本与地磅仅用标准库）
├── .dockerignore
├── collector/
│   ├── Dockerfile              # python:3.12-slim + strace，COPY 全部组件
│   └── app/
│       ├── main.py             # FastAPI 路由：受理（原子幂等签发）、排障页、控制、演练、strace、并发核验
│       ├── dashboard.html      # 排障页（单文件原生 JS，中文控制台；含同单并发核验面板与旧库对账卡）
│       ├── concurrency.py      # 同单 N 路 Barrier 真实 HTTP 齐发（网页并发面板的服务端驱动）
│       ├── debug_pipe.py       # 调试管道：pipe/读线程暂停/写满阻塞/停用唤醒/换代
│       ├── storage.py          # SQLite：tickets 主键幂等、receipts 原子 find-or-create、跳号高水位续号、drill_events
│       ├── drill.py            # 演练状态机、前后对照快照、补齐判定、重报核验
│       ├── trace.py            # strace 采集 + 日志解析（合并 unfinished/resumed 行）
│       └── config.py
├── scale/
│   └── scale_sim.py            # 模拟地磅：持续报送 + 事件流 + :8081 重报控制口
├── scripts/
│   ├── run_drill.py            # 端到端演练驱动器（标准库，compose/本机通用）
│   ├── seed_legacy_db.py       # 【新】生成带跳号的旧库样例 data/archive.db + 清单（后缀 1,2,3,5,7,9）
│   ├── verify_fix.py           # 【新】修复验收驱动：旧号对账/跳号续号/24 路并发/重启续报（first/post-restart）
│   ├── compose_verify.sh       # 【新】Docker Compose 验收编排：播种→启动→首轮→SIGKILL 强制重启→次轮
│   ├── native_verify_fix.sh     # 【新】无 Docker 时的本机等价验收（venv + kill -9 重启）
│   ├── compose_drill.sh        # Docker Compose 一键卡单演练包装
│   ├── native_run.sh           # 无 Docker 本机试跑（venv + 解包 strace 外部包装）
│   └── native_stop.sh
├── data/                       # 共享卷（bind mount）：随仓库附带 seed_legacy_db.py 生成的跳号旧库样例
│   ├── archive.db              #   跳号样例库（6 条旧回执，缺口 4/6/8；含未送达单 …000009）
│   └── legacy-sample-manifest.json
└── reports/
    ├── drill-report-<ts>.md    # 最近一次真实演练报告（人读）
    ├── verify-fix-<ts>-*.json  # 【新】幂等/跳号/重启验收结构化结果（first + post-restart）
    └── artifacts/              # strace 原始日志、fd 映射、卡单快照、修复前复现证据 before-fix-probe.json
```

---

## 4. 用 Docker Compose 演练（交付主路径）

前置：Docker Engine + Compose v2，能访问 PyPI 与 Debian 源（构建镜像时安装依赖与 strace）。

```bash
# 1) 构建并启动 collector + scale（后台）
docker compose up -d --build

# 2) 打开排障页
#    浏览器: http://localhost:8000

# 3a) 手动演练（在网页上按顺序点按钮，每步都有实时数据）：
#     ① 暂停调试读端
#     → 等“积压待回执/管道阻塞写线程”上涨到 ~24、管道内核积压 ≈ 4096
#     → 点“🔍 抓取 strace 实测”（选 16s；可在采集窗口内点②）
#     ② 网页停用调试输出（关键修复）
#     → 观察“补齐耗时”横幅、右侧补回回执清单、PID 前后一致
#     → 点“↻ 重报卡单原单（经模拟地磅）”核验只留一条归档
#     ③ 恢复后点“重新启用调试输出”，确认新管道 inode 与字节流恢复
#
# 3b) 或一键自动演练（等价于把上面的点击用同一组 API 自动化）：
docker compose --profile drill run --rm drill
# 等价包装： bash scripts/compose_drill.sh
```

自动演练结束后：

- 终端打印 `检查 11/11 通过`；
- 报告：`reports/drill-report-<时间戳>.md`
- 结构化数据：`reports/drill-result-<时间戳>.json`
- 原始证据：`reports/artifacts/stuck-*.log`（容器内 strace 记录）、`fd-map-*.txt`

常用运维：

```bash
docker compose ps
docker compose logs -f collector scale
docker compose down          # 停止；加 -v 可连同 ./data 数据卷内容清理（卷是 bind mount）
```

---

## 5. 本机无 Docker 时的等价试跑（本次交付前实际执行的方式）

当前交付环境没有 Docker 守护进程、无 root/`CAP_SYS_PTRACE`、用户命名空间被禁，
因此无法在这里真正执行 `docker compose`；我用**同一套应用代码**在本机完成了真实试跑：

```bash
bash scripts/native_run.sh            # 建 venv 装依赖、解包用户态 strace 6.1+libunwind、
                                      # strace 作为父进程 -f 包装启动 collector、启动 scale、
                                      # 运行 scripts/run_drill.py，产出报告
bash scripts/native_run.sh --keep     # 演练后保留进程，可开 http://127.0.0.1:8000 看页面
bash scripts/native_stop.sh           # 停止
```

`native_run.sh` 把 strace 的 `LD_LIBRARY_PATH` 指向解包到 `.tools/` 的 libunwind，
不需要 root；外部 strace 从进程启动就跟踪全部线程，完整录到“阻塞入口 → 停用 → EPIPE 返回”。

---

## 6. 实测结果（最近一次全绿演练 `20261208-165553`，本机真实运行）

> 完整内容见 `reports/drill-report-20261208-165553.md` 与
> `reports/drill-result-20261208-165553.json`；原始 strace：`reports/artifacts/native-strace.log`
> （619 KB，24 条 EPIPE 样本）、fd 映射：`reports/artifacts/fd-map-20261208-165107.txt`。

| 环节 | 实测数字 |
|---|---|
| 采集器 PID（切换前/后） | `1464` → `1464`（**原进程未重启**） |
| 调试管道 | 容量 4096 B；暂停后约 6.6 s 写满，内核积压 4025 B；故障代次 inode `1348129649` |
| 卡单规模 | 停用 T0 冻结积压 **24 张**已归档未回执单（24 个地磅并发请求全部阻塞在管道 write） |
| strace 取证 | 对 `pipe:[1348129649]` 的 write：78 次调用，其中 **24 次长阻塞/EPIPE**，最大单次阻塞 **8.515 s**；日志含 `write(7<pipe:[…]>, "DBG … ticket=WB20261208-WB01-000082 …", 113 <unfinished …>)` 与 `<... write resumed>) = -1 EPIPE <…s>`；`/proc/1464/fd` 中 `6/7 -> pipe:[1348129649]` |
| 网页停用后补齐 | 服务端时间差 **168 ms** 补回 24 张回执；驱动器轮询观测 **480 ms** |
| 地磅视角 | 24 条原始回执事件覆盖 24 张单；首批/末批回执到达相对 T0 为 **+28 ms / +313 ms**；地磅侧单请求测得等待 4.8~8.7 s（即真实卡单时长） |
| 前后归档/回执条数 | 基线 **18 归档 / 18 回执** → 补齐后 **108 / 108**（报告对照表）；恢复后继续受理，归档 124 → 145 |
| 重报原单 `WB20261208-WB01-000082` | 该单号归档行数 **1→1（Δ=0）**，`report_count 1→2`；返回原回执 `R20261208-000055`；驱动器再直接重报一次仍 `duplicate=true`、回执不变 |
| 重新启用调试输出 | 新代次 gen2、新 inode `1348137859`、新读线程立即消费（`bytes_read=230B` 并持续增长） |
| 自动检查 | **11/11 PASS，进程退出码 0** |

页面“切换前后对照”面板展示的就是上述结构：两张快照卡（PID/调试状态/归档条数/回执条数/
基线回执单号 vs 本次补回的 `R… ← WB… · 重量 · 等待 ms` 清单）、大号补齐耗时横幅、
重报去重卡与四项 verdict 徽章；strace 面板给出元凶 inode、统计与关键实测行。

---

## 7. 排障页与 API 一览

页面 `GET /` 为自包含单文件（无构建步骤、无外部 CDN），每秒轮询状态。主要 API：

| 方法/路径 | 作用 |
|---|---|
| `POST /api/tickets` | 地磅报送过磅单 `{ticket_no, weight_kg, vehicle?}` → 回执。**2026-12-08 起原子幂等签发**：同单并发/重报/重启续报均返回库内唯一原回执，签发日志每单一次；跳号库按最大后缀续号 |
| `GET /api/health` / `GET /api/status` | PID、uptime、归档/回执/积压计数、管道 inode/积压字节/阻塞线程明细 |
| `GET /api/receipts/sequence` | 【新】回执序号对账：`receipt_count / max_seq / next_seq / gaps` |
| `POST /api/drill/concurrent-same-ticket` | 【新】网页并发面板后端：`{ticket_no?, count(2-64), weight_kg}` 服务端 Barrier 真实 HTTP 齐发同单，返回逐响应 + 库对照 + 6 项 verdict |
| `GET /api/drill/legacy-manifest` | 【新】跳号旧库样例清单（seed_legacy_db.py 写入；无样例时 `available=false`） |
| `POST /api/debug/reader/pause` / `/resume` | 暂停/恢复调试管道读端 |
| `POST /api/debug/output/disable` | **在线停用调试输出并关闭读端，唤醒阻塞写**（关键修复） |
| `POST /api/debug/output/enable` | 重建管道与读线程，恢复调试输出 |
| `POST /api/drill/reset` | 清空业务数据并换新管道（演练可重复） |
| `POST /api/drill/strace` `{seconds}` | 容器内 `strace -f -p <pid>` 限时采集并解析 |
| `GET /api/drill/traces` / `/trace/analyze?name=` / `/trace/raw?name=` | trace 清单、结构化解析、原始日志 |
| `POST /api/drill/replay-original` `{ticket_no?}` | 经地磅控制口触发重报并核验去重 |
| `GET /api/drill/state` / `/comparison` | 演练状态机与前后对照（PID/单号/条数/耗时/verdict） |
| `GET /api/receipts` / `/api/tickets` / `/api/scale/events` | 明细与地磅事件流 |
| `http://localhost:8081/control/replay`（scale 容器） | 模拟地磅控制口：`POST {ticket_no, weight_kg}` 触发本人重报 |

---

## 8. 交付前试跑中实际发现并修复的问题

不是一次性写对的——按要求“核对改动并试跑卡单和恢复”，前几轮真实试跑暴露并修复了：

1. **线程池饥饿自锁（最关键）**：首跑在卡单后停用请求 30s 超时。根因是受理用
   `asyncio.to_thread` 占用 asyncio 默认池（8 核→12 线程），12 个线程全阻塞在管道写，
   停用动作的 `to_thread(close)` 排队等死锁。改为同步端点走 AnyIO 大线程池（256）后，
   24 个地磅并发全部能同时阻塞、停用瞬间执行并唤醒全部写者。
2. **重跑去重的统计口径**：初版用“全库 `COUNT(*)` 前后差”判定，重报等待窗口内地磅仍在
   报新单号导致 Δ=1 误报 FAIL。改为按**被重报单号自身的归档行数（恒为 1）**判定，
   全库增长仅作对照展示。
3. **strace 长阻塞行是两段式**：`write(...) <unfinished ...>` 与 `<... write resumed>) = EPIPE <dur>`
   分行，初版解析器只认完整行导致样本为 0；解析器改为按 TID 合并入口/续行后，
   稳定提取 24 条 EPIPE 与秒级耗时。
4. **报告快照时序**：报告最初在重报/重新启用之前取 comparison，导致第 3 节“未执行重报”、
   恢复信息为空；改为全部步骤完成后取最终对照。
5. **观测反馈膨胀**：曾让采集器进程内解析正在被外层 strace 跟踪的实时日志，读取 syscall
   被 strace 回记进同一文件造成日志涨到 GB 级、解析超时；改为演练驱动器在独立进程本地解析
   外部 trace，且本机 strace 收窄跟踪范围，证据日志降到 ~0.6 MB。

每轮修复后都重跑了完整卡单→恢复流程，最终 `11/11 PASS`。

---

## 9. 未完成 / 限制事项（如实说明）

- **本沙箱没有 Docker 二进制与守护进程，且无 root/CAP_SYS_PTRACE、用户命名空间被禁**，
  因此 `docker compose up`、`bash scripts/compose_verify.sh` 与容器内 `strace -p 1` 这条
  具体路径**未在本沙箱实际执行**；Compose 文件已通过 YAML 解析与字段核对，Shell/Python
  脚本均通过 `bash -n`/`py_compile`。但本次幂等修复的全部逻辑与原有卡单演练，都用**同一套
  应用代码**在本机 venv 完成了真实端到端验证（见第 11 节：修复验收 25/25、卡单回归 11/11，
  报告与 JSON 即实测产物）。在具备 Docker 的环境中按第 4 节与第 11.4 节执行
  `bash scripts/compose_verify.sh` 即可复现同一套检查。
- 容器内网页触发的 `strace -p 1` 依赖镜像内 strace 与 compose 的 `CAP_SYS_PTRACE`；
  若目标 Docker 环境的 seccomp/AppArmor 更严格，可改用
  `docker compose exec collector strace -f -tt -T -yy -p 1 -o /data/traces/manual.log`，
  再在页面“解析所选记录”中选择该文件。
- 演练使用固定的 4096 字节管道与 6 单/s、24 并发参数以保证数十秒内可复现；
  生产语义的“调试日志异步化/背压丢弃/独立调试消费者”是本次故障的工程化收口建议，
  当前实现已保证调试写失败不影响回执（停用即丢弃 + EPIPE 吞掉），但未做带界队列等
  生产级调试通道。
- 未提交 git commit（按约定仅在明确要求时提交）；所有改动在工作区，初始提交为空树。

---

## 10. 复现实验速查

```bash
# Docker（交付形态，推荐）：跳号旧库样例 + 并发验收 + 强制重启续报，一条龙
bash scripts/compose_verify.sh
# 等价手动步骤见第 11.4 节；随后浏览器开 http://localhost:8000 用新面板自行并发对照

# Docker：原有卡单 -> strace -> 停用 -> 补齐 -> 重报 -> 恢复 全流程
bash scripts/compose_drill.sh
# 然后阅读 reports/drill-report-*.md，浏览器开 http://localhost:8000

# 本机无 Docker（已在本环境验证通过）
bash scripts/native_verify_fix.sh     # 幂等/跳号/重启验收（25 项检查，含 kill -9 重启）
bash scripts/native_run.sh            # 原有卡单/恢复完整演练（11/11）
cat "$(ls -t reports/drill-report-*.md | head -1)"
```

---

## 11. 2026-12-08 修复交付：同单并发回执唯一、跳号旧库续号、强制重启续报

> 需求：地磅并发报送同一张过磅单时两次都成功、回执号却不同；采集器带着有跳号的旧库
> 重启后，新单可能归档成功却返回 500。要求修复 `/api/tickets`，让同一张单的原样重报
> 都返回库里唯一回执、签发日志只记一次；沿用 SQLite WAL 数据卷与原回执格式，旧回执按
> 原号对账；回执已入库未送达时重启重报拿回原号；旧库有跳号时新单首次报送也拿未占用号；
> 网页保留原有卡单/在线恢复演练并可并发报同单对照；Docker Compose 启动并附带跳号样例与
> 强制重启步骤。本节记录根因、改动、实测与余项。

### 11.1 修复前缺陷复现（原始 HEAD 代码，实测证据 `reports/artifacts/before-fix-probe.json`）

用 `git archive HEAD` 取出修复前代码到隔离目录，挂载 `scripts/seed_legacy_db.py` 生成的
跳号库（回执后缀 `1,2,3,5,7,9`，缺口 `4,6,8`，共 6 条；含未送达旧单
`WB-LEGACY-UNDELIVERED-01 → R20261208-000009`），在 :8010 启动旧代码：

1. **跳号库 → 新单 500（确定性）**：`POST /api/tickets` 新单号返回 `HTTP 500 Internal Server Error`；
   直读库确认 `tickets` 已插入 1 行、`receipts` 0 行（“归档成功却 500”）。
   根因：旧 `Storage` 用 `SELECT COUNT(*) FROM receipts`（=6）初始化内存序号，
   `next_receipt_no()` 先 +1 得 7，生成 `R20261208-000007`——该号正是旧库中
   `WB-LEGACY-0005` 的已有回执（主键冲突）；`INSERT OR IGNORE` 把冲突静默丢弃，
   `insert_receipt()` 按新单号 `get_receipt()` 取回 `None`，受理路径随后取 `r["wait_ms"]`
   抛 `TypeError` → 500。
2. **同单并发 → 两个回执号 + 两条签发日志**：24 个线程用 Barrier 齐发同一张全新单，
   24 个响应全部 HTTP 200，但响应里的回执号去重为 **2 个**：
   `R20261208-000008` 与 `R20261208-000009`（其中 `…000009` 还是旧库那张未送达单的原号）；
   库中该新单只有 `R…000008` 一行，而 `drill_events` 里该单有 **2 条**
   `receipt_issued`（落败方写入了自己尝试的幻影号）。
   根因：旧受理路径“入口查 `existing_receipt` → 归档 → 调试管道 → 各自 `next_receipt_no()`
   → `INSERT OR IGNORE` → **用请求局部变量 `receipt_no` 拼响应**”是跨多个锁临界区的
   check-then-act；并发双方都在回执落库前通过入口检查，分到不同序号；落败插入被
   `receipts.ticket_no UNIQUE` / `receipt_no PRIMARY KEY` 拒绝后被 `OR IGNORE` 吞掉，
   响应却仍回自己尝试的号，并照写签发日志。

### 11.2 修复内容（改动清单）

**`collector/app/storage.py`（核心）**

- 序号初始化改为扫描全部回执号、取数字后缀的**最大值高水位**
  （`receipt_seq_suffix` / `_max_receipt_seq_locked`），不再用 `COUNT(*)`；
  `_allocate_receipt_no_locked()` 分配前逐号查占用，撞号自动递增——跳号库、外部写入、
  多进程序号竞争都能拿到未占用号。回执格式仍是 `R{UTCYYYYMMDD}-{seq:06d}`，旧号不改写。
- 新增 `get_or_create_receipt(...) -> (row, created)`：在 `Storage` 全局 `RLock` +
  单连接的同一临界区内原子完成“按 `ticket_no` 查已有回执 → 分配未占用号 → 普通 INSERT
  → commit”；遇 `sqlite3.IntegrityError` 回滚后重查（本单已有则返回原行 `created=False`；
  仅回执号主键竞争则换号重试，最多 64 次）。
- 旧 `insert_receipt()` 去掉 `INSERT OR IGNORE` 的静默吞冲突，改为冲突回滚并以库内
  该单回行为准（保留兼容签名）。
- 新增 `receipt_sequence_info()`（count/max/next/gaps）与
  `count_receipt_issued_for_ticket()`（按 `drill_events` 明细子串核对签发日志条数）。
- `reset()` 清空后序号归零，演练可重复。

**`collector/app/main.py`（受理路径）**

- `ingest_ticket()` 保持演练刻意固定的顺序 **归档 → 调试管道同步写（卡单阻塞点不变）→
  原子签发回执**；`accepted_ms` 仍在受理起点记录，`wait_ms` 继续包含管道阻塞时长。
- 响应统一由 `_ticket_response()` 构造，**回执号一律取库内回执行**；只有
  `created=True` 才写一条 `receipt_issued`。响应新增 `issued_now`；
  `duplicate/idempotent_replay = not created`（并发落败、顺序重报、重启续报均为 true）。
- 新增 `GET /api/receipts/sequence`、`GET /api/drill/legacy-manifest`、
  `POST /api/drill/concurrent-same-ticket`（服务端 N 路真实 HTTP 齐发 + 库对照 +
  6 项 verdict）。应用版本升至 `1.1.0`。

**`collector/app/concurrency.py`（新）**：`fan_out_same_ticket()` 用 `threading.Barrier`
让 N 个线程同时对 `config.COLLECTOR_SELF_URL`（默认 `http://127.0.0.1:8000`）发真实
`POST /api/tickets`，逐路回收状态/回执号/耗时/错误。

**`collector/app/dashboard.html`**：在指标卡下方新增全宽面板
“🔁 同一张单并发报送 · 回执号唯一性核验”——单号（可留空自动生成）/路数(8/16/24/32)/重量
输入、一键齐发；结果区给 6 个 verdict 徽章、汇总（齐发/完成/墙钟/状态计数/响应号集合/
库内唯一回执/行数与签发日志数/序号高水位与缺口）和**逐请求对照表**（HTTP、响应回执号、
首次签发 vs 幂等返回、耗时、是否与库一致）。其下“🧰 跳号旧库样例”卡展示旧号缺口与
`WB-LEGACY-UNDELIVERED-01 → R…000009`，并可一键重报对照原号；页脚每秒刷新序号对账行。
原有的演练控制、前后对照、事件流、strace、阻塞线程、最近回执等面板与轮询逻辑全部保留。

**脚本与编排**

- `scripts/seed_legacy_db.py`（新，纯标准库）：确定性重建 `data/archive.db` 跳号样例
  （schema 与应用一致、WAL、checkpoint 后留自包含库）并写 `data/legacy-sample-manifest.json`，
  内含旧号集合、缺口、旧代码撞号推演、修复后预测首新号 `R{day}-000010` 与未送达单原号。
- `scripts/verify_fix.py`（新，纯标准库，宿主机 `python3` 可跑）：`--round first` 与
  `--round post-restart` 两轮；除调用新端点外，还在驱动进程内独立做 24 路 Barrier 直打
  `/api/tickets`，并用 sqlite3 直读数据卷做 ground truth；状态落 `data/verify-state.json`
  供重启轮回放；产出 `reports/verify-fix-<ts>-<round>.json`。
- `scripts/compose_verify.sh`（新）：`docker compose down` → 播种 `./data` →
  `docker compose up -d --build` → 等健康 → `verify_fix first` →
  **`docker compose kill -s KILL collector` 强制杀容器再 `docker compose up -d collector`**
  （WAL bind 卷不动）→ `verify_fix post-restart`。
- `scripts/native_verify_fix.sh`（新）：本沙箱无 Docker 时的等价编排（建/复用 `.venv`、
  播种、起最终代码 collector、首轮、`pkill -9` 强杀并重启、次轮），日志在
  `reports/artifacts/verify-fix-*.log`。
- `docker-compose.yml`：collector 显式注入 `COLLECTOR_SELF_URL=http://127.0.0.1:8000`。

### 11.3 实测结果（本环境 2026-12-08，本机 venv + 同一套代码真实运行）

**A. 修复验收 `scripts/native_verify_fix.sh`：第一轮 13/13、强制 kill -9 重启后第二轮 12/12，共 25/25 PASS**

结构化结果：`reports/verify-fix-20261208-204538-first.json`、
`reports/verify-fix-20261208-204541-post-restart.json`；控制台：
`reports/artifacts/verify-fix-first.log`、`verify-fix-post-restart.log`。

| 场景 | 实测 |
|---|---|
| 跳号库启动对账 | `receipt_count=6 max_seq=9 next_seq=10 gaps=[4,6,8]`（与样例清单一致） |
| 旧库首张全新单 | `WB-VERIFY-GAP-*` 一次 **200**，拿到预测号 **`R20261208-000010`**（报送前号集合中不存在），`issued_now=true`；立即原样重报回 `…000010`、`duplicate=true`；该单 `receipt_issued` 日志 **1 条** |
| 回执已入库未送达旧单 | 重启前重报 `WB-LEGACY-UNDELIVERED-01` → **`R20261208-000009`**（原号）；库内 tickets=1/receipts=1/签发日志=1（仅播种那条） |
| 24 路并发同单（驱动直连） | 24/24 HTTP 200，Barrier 齐发墙钟 **48.1 ms**；响应回执集合唯一 **`R20261208-000011`** = 库号；`issued_now` 响应恰 **1** 个、23 个 `duplicate`；库内 tickets=1、receipts=1、签发日志=1 |
| 网页并发端点（16 路） | `POST /api/drill/concurrent-same-ticket` 返回 `ok=true`，6 项 verdict 全 true，库号 `R20261208-000012` |
| 强制重启 | `kill -9` 采集器后 PID **355 → 431**；first 轮全部单号（`…000010/11/12` 与旧单 `…000009`）在重启后重放**全部拿回原号**，各单回执行数与签发日志数仍为 1 |
| 重启后新并发/新单 | 重启后 24 路并发同单 → 唯一 **`R20261208-000013`**（issued_now=1、日志=1）；重启后全新单 → **`R20261208-000014`**，未占用、无 500 |
| 最终代码冒烟（v1.1.0，隔离库） | 页面新面板/修复后 JS 均被服务且 `node --check` 通过；8 路网页并发端点全绿且首张新单精确续号 `…000010`；旧单重报回 `…000009` |

**B. 原有卡单/在线恢复回归 `bash scripts/native_run.sh`：检查 11/11 PASS，退出码 0**

报告 `reports/drill-report-20261208-204929.md`、结构化 `reports/drill-result-20261208-204929.json`、
strace `reports/artifacts/native-strace.log`（614 KB）。修复后的受理路径仍保持“归档→管道阻塞→
回执”时序：暂停读端后 **6.84 s** 管道写满（内核积压 4068/4096 B，inode `1355584647`）；
strace 对该 pipe 的 write 共 81 次、**24 次长阻塞/EPIPE、最大单次 8.586 s**，解析 verdict
与调试管道 inode 一致；网页停用后冻结积压 **24 张**，服务端 **72 ms**（驱动器观测 368.7 ms）
补回 24 张回执，PID **630 前后一致（原进程未重启）**；经地磅控制口重报卡单原单
`WB20261208-WB01-000083` 返回原回执 **`R20261208-000063`**，该单号归档行 1→1（Δ=0）、
`report_count 1→2`，驱动器直接交叉重报仍 `duplicate=true` 同号；重新启用调试输出为
gen2、新 inode `1355600989`，读线程恢复消费（`bytes_read>0`），归档 127→146 继续受理。

**C. 改动核对**：全部 Python 通过 `py_compile`；dashboard 内联脚本通过 `node --check`；
两个 shell 脚本通过 `bash -n`；`docker-compose.yml` 通过 YAML 解析；新脚本均可执行。
工作区 `/workspace/data/archive.db` 已重新播种为干净的跳号样例（启动即带样例；
`docker compose up` 后可直接在网页旧库卡与并发面板对照）。

### 11.4 Docker Compose 复现步骤（交付主路径，在有 Docker 的机器上）

```bash
# 一条龙：播种跳号旧库 → 构建启动 → 首轮验收 → SIGKILL 强制重启 collector → 重启续报验收
bash scripts/compose_verify.sh

# 或手动分步（与任务要求的“附带样例 + 强制重启步骤”一致）：
python3 scripts/seed_legacy_db.py --data-dir ./data     # 已随仓库 data/ 附带样例，可跳过
docker compose up -d --build                            # 启动 collector(:8000) + scale(:8081)
python3 scripts/verify_fix.py --base-url http://127.0.0.1:8000 \
  --data-dir ./data --round first                       # 13 项：旧号对账/跳号续号/24 路并发/网页端点
docker compose kill -s KILL collector                   # 强制重启（模拟崩溃；./data WAL 卷保留）
docker compose up -d collector
python3 scripts/verify_fix.py --base-url http://127.0.0.1:8000 \
  --data-dir ./data --round post-restart                # 12 项：原号回放 + 重启后并发/新单
# 浏览器 http://localhost:8000 → “同一张单并发报送”面板：
#   输入任意单号（或留空自动生成）→ 选 24 路 → 点按钮，逐行对照响应回执号与库中唯一回执
# 原有卡单演练仍按第 4 节按钮顺序或 `docker compose --profile drill run --rm drill`
docker compose down                                     # 停止；./data 为 bind mount，不加 -v 不删库
```

> 说明：Compose 下 `scale` 服务同时以 6 单/s 报送新单号，会消耗 `…000010` 之后的序号，
> 因此 `verify_fix` 用“报送前库内回执号集合”判定新号未占用（不依赖固定序号），
> 并以直读 SQLite 的行数/日志数作为最终 ground truth；网页面板的 verdict 同样以查询时刻
> 库内行为准。

### 11.5 余项与设计边界

- 本沙箱无 Docker 守护进程，Compose 构建/编排与容器内 `strace -p 1` 未在此环境实跑；
  已用同一套代码在本机完成等价的 25 项修复验收与 11/11 卡单回归。Docker 环境首次执行
  `scripts/compose_verify.sh` 若有环境差异（如内核拒绝 `F_SETPIPE_SZ`、seccomp 限制
  ptrace），应用对管道容量与 strace 不可用均有降级处理，不影响幂等修复本身。
- 幂等键为 `ticket_no`（与 `tickets` 主键、`receipts.ticket_no UNIQUE` 及既有演练语义
  一致）；同一单号若携带**不同重量/车辆**，当前仍以库内首张回执为准（任务场景是“原样
  重报”）。若未来需要把“同号不同载荷”判为冲突，可在 `get_or_create_receipt` 增加
  载荷哈希比对。
- 回执序号沿用旧的全局单调后缀语义（日期前缀仅为可读标签，不按日清零）；单采集器实例 +
  大线程池是当前部署形态。`get_or_create_receipt` 的 IntegrityError 收敛已为多进程/多
  worker 留了正确性兜底，但网页并发端点的 loopback 齐发与 256 线程池按单实例设计；
  多副本部署需把 `/api/tickets` 后的序号分配完全交给 SQLite 唯一约束重试（已具备）并
  另行压测。
- 调试通道仍是“同步写 + 4096 管道 + 失败吞掉”的演练实现；生产级带界异步调试通道
  （背压/丢弃策略）仍是第 9 节记录的工程化收口建议，本次未改动其故障机理与演练能力。
- 未创建 git commit（按约定仅在明确要求时提交）；全部改动在工作区，新脚本与新模块均为
  未跟踪/已修改状态，可直接 `git add` 后提交。
