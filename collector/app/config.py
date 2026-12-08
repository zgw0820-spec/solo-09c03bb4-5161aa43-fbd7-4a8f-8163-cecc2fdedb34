"""采集器运行配置：全部可通过环境变量覆盖，容器与本机直跑共用同一套代码。"""
from __future__ import annotations

import os
from pathlib import Path


def _default_data_dir() -> str:
    # collector/app/config.py -> 仓库根/data
    return str(Path(__file__).resolve().parents[2] / "data")


DATA_DIR = os.environ.get("DATA_DIR", _default_data_dir())
TRACE_DIR = os.path.join(DATA_DIR, "traces")
DB_PATH = os.path.join(DATA_DIR, "archive.db")
SCALE_EVENTS_PATH = os.path.join(DATA_DIR, "scale-events.jsonl")
DEBUG_LOG_PATH = os.path.join(DATA_DIR, "debug-pipe.log")

# 模拟地磅自带的控制服务（触发“重报原单”走真实的 地磅->采集器 HTTP 链路）
SCALE_CONTROL_URL = os.environ.get("SCALE_CONTROL_URL", "http://127.0.0.1:8081").rstrip("/")

# 采集器访问自身 /api/tickets 的基址（网页“同单并发”核验在服务端用真实
# loopback HTTP 齐发；容器内 uvicorn 绑定 0.0.0.0，127.0.0.1 即可）。
COLLECTOR_SELF_URL = os.environ.get("COLLECTOR_SELF_URL", "http://127.0.0.1:8000").rstrip("/")

# 调试管道容量（字节）。Linux 管道最小容量为一个页（4096），
# 压到最小值可以在几秒内被调试行写满，便于演练复现。
DEBUG_PIPE_SIZE = int(os.environ.get("DEBUG_PIPE_SIZE", "4096"))

# strace 采集默认时长
STRACE_SECONDS = int(os.environ.get("STRACE_SECONDS", "16"))

APP_VERSION = "1.1.0"  # 1.1: 同单并发回执唯一 + 跳号旧库高水位续号 + 重启原号对账


def ensure_dirs() -> None:
    Path(DATA_DIR).mkdir(parents=True, exist_ok=True)
    Path(TRACE_DIR).mkdir(parents=True, exist_ok=True)
