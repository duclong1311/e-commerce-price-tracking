#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="${PROJECT_DIR}/logs"
LOCK_FILE="${PROJECT_DIR}/pipeline.lock"

mkdir -p "${LOG_DIR}"
DATE_STAMP="$(TZ='Asia/Ho_Chi_Minh' date +%Y-%m-%d)"
LOG_FILE="${LOG_DIR}/pipeline_${DATE_STAMP}.log"

exec 9>"${LOCK_FILE}"
if ! flock -n 9; then
  echo "[$(date -Is)] Another pipeline instance is already running. Exiting." >> "${LOG_FILE}"
  exit 0
fi

{
  echo "============================================================"
  echo "[$(date -Is)] Starting daily ShopeeFood hybrid pipeline"
  cd "${PROJECT_DIR}"
  "${PROJECT_DIR}/.venv/bin/python" -m pipeline.run_daily "$@"
  echo "[$(date -Is)] Finished daily ShopeeFood hybrid pipeline"
} >> "${LOG_FILE}" 2>&1
