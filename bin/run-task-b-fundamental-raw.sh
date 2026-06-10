#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
export PYTHONPATH="$PROJECT_ROOT/src:${PYTHONPATH:-}"
PYTHON_BIN=${PYTHON_BIN:-python3}
if [[ -x "$PROJECT_ROOT/.venv/bin/python" ]]; then
  PYTHON_BIN="$PROJECT_ROOT/.venv/bin/python"
fi

"$PYTHON_BIN" -m quant_pipeline.collectors.collect_fundamental_raw "$@"
