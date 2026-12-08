#!/usr/bin/env bash
# Docker Compose 交付验收：
#   播种“带跳号的旧库样例”(./data/archive.db)
#   -> docker compose 构建并启动 collector + scale
#   -> 第一轮 verify_fix（旧库对账 / 新单不撞号 / 24 路并发同单 / 网页端点）
#   -> 强制重启 collector（SIGKILL 容器，模拟进程崩溃后拉起，WAL 数据卷保留）
#   -> 第二轮 verify_fix（重启后续报：原号回放 + 重启后并发）
#
# 用法: bash scripts/compose_verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PY="${PYTHON:-python3}"

wait_health() {
  local url="http://127.0.0.1:8000/api/health"
  for i in $(seq 1 120); do
    if curl -fsS "$url" >/dev/null 2>&1; then
      echo "[compose-verify] collector 健康 (等待 ${i}s)"
      return 0
    fi
    sleep 1
  done
  echo "[compose-verify] collector 健康检查超时，最近日志：" >&2
  docker compose logs --tail=80 collector >&2 || true
  return 1
}

echo "[compose-verify] 1/6 停止旧编排（bind mount ./data 保留）"
docker compose down

echo "[compose-verify] 2/6 生成带跳号的旧库样例 ./data/archive.db"
"$PY" scripts/seed_legacy_db.py --data-dir ./data

echo "[compose-verify] 3/6 构建并启动 collector + scale"
docker compose up -d --build
wait_health

echo "[compose-verify] 4/6 第一轮验收：跳号旧库对账 + 同单并发"
"$PY" scripts/verify_fix.py \
  --base-url http://127.0.0.1:8000 \
  --data-dir ./data --report-dir ./reports \
  --round first --concurrency 24

echo "[compose-verify] 5/6 强制重启 collector：SIGKILL 容器后重新拉起（数据卷/WAL 不动）"
docker compose kill -s KILL collector || true
sleep 2
docker compose up -d collector
wait_health
sleep 2

echo "[compose-verify] 6/6 第二轮验收：强制重启后的续报与并发"
"$PY" scripts/verify_fix.py \
  --base-url http://127.0.0.1:8000 \
  --data-dir ./data --report-dir ./reports \
  --round post-restart --concurrency 24

echo
echo "[compose-verify] ✅ 全部验收完成。"
echo "  - 网页并发对照: http://localhost:8000 （“同单并发报送 · 回执号唯一性核验”面板）"
echo "  - 结构化结果:   reports/verify-fix-*.json"
echo "  - 日常停止:     docker compose down   （加 -v 会清理匿名卷；./data 是 bind mount）"
