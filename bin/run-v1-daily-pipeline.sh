#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 2 ]]; then
  cat >&2 <<'MSG'
Usage:
  ./bin/run-v1-daily-pipeline.sh START_DATE END_DATE [extra collector args]

Example:
  ./bin/run-v1-daily-pipeline.sh 2026-04-29 2026-04-29 --limit 20
MSG
  exit 1
fi

START_DATE=$1
END_DATE=$2
shift 2
STOCK_DAILY_SOURCE=${MARKET_STOCK_DAILY_SOURCE:-tushare}

./bin/healthcheck.sh
./bin/run-task-a-market-raw.sh --start-date "$START_DATE" --end-date "$END_DATE" --stock-daily-source "$STOCK_DAILY_SOURCE" --allow-partial-status "$@"
./bin/run-task-b-fundamental-raw.sh --start-date "$START_DATE" --end-date "$END_DATE" "$@"
./bin/run-task-ods.sh --job all
./bin/run-task-c-build-dwd.sh --end-date "$END_DATE"
./bin/run-task-d-build-factor-panel.sh --start-date "$START_DATE" --end-date "$END_DATE"
./bin/run-task-e-strategy-suggestions.sh --start-date "$START_DATE" --end-date "$END_DATE"
