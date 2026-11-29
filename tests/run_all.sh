#!/usr/bin/env bash
# 一键跑全部联调测试（依赖 h2/flask 已在当前 Python 环境可用）
set -euo pipefail
cd "$(dirname "$0")/.."
PY="${PYTHON:-python3}"
"$PY" tests/e2e_test.py
"$PY" tests/frame_stress_test.py
