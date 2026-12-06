#!/usr/bin/env bash
# T08 (Hoà) — Tải PaySim từ Kaggle (cần ~/.kaggle/kaggle.json)
set -euo pipefail
# kaggle được cài trong .venv (make setup): dùng luôn, không cần activate
[ -d .venv/bin ] && PATH="$PWD/.venv/bin:$PATH"
command -v kaggle >/dev/null || { echo "thiếu 'kaggle': chạy 'make setup'"; exit 1; }
mkdir -p data/raw
kaggle datasets download -d ealaxi/paysim1 -p data/raw --unzip
ls -lh data/raw
