#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$PROJECT_ROOT"

if ! python3 -m venv .venv >/dev/null 2>&1; then
  cat >&2 <<'MSG'
Failed to create .venv. On Debian/Ubuntu install the venv package first:

  sudo apt install python3.12-venv

Then rerun:

  ./bin/bootstrap-python-env.sh
MSG
  exit 1
fi

.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -r requirements.txt

echo "Python environment ready: $PROJECT_ROOT/.venv"
