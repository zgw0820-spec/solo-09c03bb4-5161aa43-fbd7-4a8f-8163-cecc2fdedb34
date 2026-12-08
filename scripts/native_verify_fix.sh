#!/usr/bin/env bash
# 本机无 Docker 时的等价验收（与 compose_verify.sh 同一套应用代码与同一个
# scripts/verify_fix.py 驱动）：
#   建/复用 .venv -> 播种跳号旧库 ./data -> 启动固定代码的 collector(:8000)
#   -> 第一轮验收 -> kill -9 强制重启 collector -> 第二轮验收。
#
# 用法: bash scripts/native_verify_fix.sh [--keep]
#   --keep  验收结束后保留 collector 进程，可开 http://127.0.0.1:8000 手动看页面
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV="$ROOT/.venv"
DATA="$ROOT/data"
ART="$ROOT/reports/artifacts"
KEEP=0
[ "${1:-}" = "--keep" ] && KEEP=1

mkdir -p "$DATA" "$ART"

# ---------- 1. venv + 依赖（与 native_run.sh 相同的引导方式） ----------
if [ ! -x "$VENV/bin/python" ]; then
  echo "[native-verify] 创建 venv（--without-pip + get-pip 引导）"
  python3 -m venv --without-pip "$VENV"
  curl -sS https://bootstrap.pypa.io/get-pip.py | "$VENV/bin/python" -I -
fi
"$VENV/bin/python" -m pip install -q -r "$ROOT/requirements.txt"

# ---------- 2. 清理可能占用 8000 的旧 collector，并播种跳号旧库 ----------
pkill -9 -f "uvicorn app.main:app" 2>/dev/null || true
sleep 1
python3 "$ROOT/scripts/seed_legacy_db.py" --data-dir "$DATA"

start_collector() {
  echo "[native-verify] 启动 collector (:8000) -> $ART/verify-collector.log"
  (
    cd "$ROOT/collector"
    DATA_DIR="$DATA" SCALE_CONTROL_URL="http://127.0.0.1:8081" \
    COLLECTOR_SELF_URL="http://127.0.0.1:8000" DEBUG_PIPE_SIZE="4096" \
    PYTHONPATH="$ROOT/collector" \
    nohup "$VENV/bin/python" -m uvicorn app.main:app --host 127.0.0.1 --port 8000 \
      >"$ART/verify-collector.log" 2>&1 &
    echo $! > "$ART/verify-collector.pid"
  )
  for i in $(seq 1 60); do
    if curl -fsS http://127.0.0.1:8000/api/health >/dev/null 2>&1; then
      echo "[native-verify] collector 健康 (${i}x0.5s)"
      return 0
    fi
    sleep 0.5
  done
  echo "[native-verify] collector 启动失败，日志末尾：" >&2
  tail -40 "$ART/verify-collector.log" >&2 || true
  return 1
}

stop_collector() {
  # 按命令行模式杀（脚本自身 cmdline 不含该模式，不会自杀）；pid 文件兜底
  pkill -9 -f "uvicorn app.main:app" 2>/dev/null || true
  if [ -f "$ART/verify-collector.pid" ]; then
    kill -9 "$(cat "$ART/verify-collector.pid")" 2>/dev/null || true
  fi
  sleep 1
}

# ---------- 3. 第一轮 ----------
start_collector
python3 "$ROOT/scripts/verify_fix.py" \
  --base-url http://127.0.0.1:8000 \
  --data-dir "$DATA" --report-dir "$ROOT/reports" \
  --round first --concurrency 24 | tee "$ART/verify-fix-first.log"

# ---------- 4. 强制重启（SIGKILL，模拟崩溃；WAL 数据卷在 ./data 不动） ----------
echo "[native-verify] 强制 kill -9 collector 并重启"
stop_collector
start_collector
sleep 1

# ---------- 5. 第二轮 ----------
python3 "$ROOT/scripts/verify_fix.py" \
  --base-url http://127.0.0.1:8000 \
  --data-dir "$DATA" --report-dir "$ROOT/reports" \
  --round post-restart --concurrency 24 | tee "$ART/verify-fix-post-restart.log"

if [ "$KEEP" -eq 0 ]; then
  stop_collector
  echo "[native-verify] 已停止 collector（--keep 可保留并访问 http://127.0.0.1:8000）"
else
  echo "[native-verify] --keep：collector 保留在 :8000；停止: pkill -9 -f 'uvicorn app.main:app'"
fi
echo "[native-verify] 结构化结果: $ROOT/reports/verify-fix-*.json"
