#!/usr/bin/env bash
# Portable refined profile: uses .env.v6 and new machine's own storage.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ -x .venv-v6/bin/python && -f .env.v6 ]] || { echo "Run bash scripts/setup-v6-portable.sh first"; exit 2; }
source .venv-v6/bin/activate
mode="${1:-sim}"
case "$mode" in
  sim) export LIVE_TICK=false STREAMLIT_PORT=8502 ;;
  live) export LIVE_TICK=true STREAMLIT_PORT=8503
    python -c 'from fintel_v6.common.settings import session_open,now; raise SystemExit(0 if session_open(now()) else "Market closed; use sim")' ;;
  *) echo "Use sim or live"; exit 2 ;;
esac
free_kb=$(df -Pk . | awk 'NR==2 {print $4}')
(( free_kb >= 3*1024*1024 )) || { echo "Less than 3 GiB free; no files deleted."; exit 2; }
unset FINTEL_RUN_ID
export V6_RUN_MODE="$mode" V6_EXTERNAL_INFRA=false V6_SKIP_DASHBOARD=false
export V6_ENGINE_READY_TIMEOUT=600 HF_HUB_OFFLINE=1 MODEL_DEVICE=cpu
export V6_RSS_REVALIDATE_RAW=true
# Stability profile: remove duplicate Silver read pressure while keeping main serving.
export V6_RECENT_SILVER_QUOTES="${V6_RECENT_SILVER_QUOTES:-false}"
export V6_ENGINE_RESTARTS="${V6_ENGINE_RESTARTS:-1}"
export PYTHONFAULTHANDLER=1 PYTHONUNBUFFERED=1
export FINTEL_ARROW_CPU_THREADS=1 ARROW_IO_THREADS=1 RAYON_NUM_THREADS=1
export SPARK_MASTER_OVERRIDE="${SPARK_MASTER_OVERRIDE:-local[$(( $(nproc) >= 4 ? 3 : $(nproc) ))]}"
export TRIGGER_SECONDS="${TRIGGER_SECONDS:-1}"
export GOLD_TRIGGER_SECONDS="${GOLD_TRIGGER_SECONDS:-60}"
export GOLD_STOCK_MAX_FILES="${GOLD_STOCK_MAX_FILES:-32}" GOLD_NEWS_MAX_FILES="${GOLD_NEWS_MAX_FILES:-32}"
export STOCK_REJECT_TRIGGER_SECONDS=300 PYTHON_BRONZE_NEWS_MAX_RECORDS=32 NEWS_MAX_FILES_OVERRIDE=1
export FINTEL_LOG_DIR="$HOME/fintel-logs"
mkdir -p "$FINTEL_LOG_DIR"
python -c 'from fintel_v6.common.settings import SCHEMA,DATA,STOCK_TOPIC,NEWS_TOPIC; print("SCHEMA:",SCHEMA,"DATA:",DATA,"TOPICS:",STOCK_TOPIC,NEWS_TOPIC)'
echo "Open private forwarded port $STREAMLIT_PORT; audit logs: $FINTEL_LOG_DIR"
exec bash scripts/run-v6-demo.sh "$mode"
