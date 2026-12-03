#!/usr/bin/env bash
# Create the host virtual environment (.venv) with pinned versions. Run from the repo root:  ./scripts/setup_venv.sh
# Needs Python 3.11 (macOS: `brew install python@3.11`). The default `python3` of this machine is pyenv 3.9.13 - do NOT use it.
set -euo pipefail
PY="${PYTHON:-$(command -v python3.11 || true)}"
if [ -z "$PY" ]; then echo "python3.11 not found (brew install python@3.11, or set PYTHON=/path/to/python3.11)"; exit 1; fi
"$PY" -c 'import sys; assert sys.version_info[:2] == (3, 11), f"need Python 3.11, got {sys.version}"'
VENV="${VENV_DIR:-.venv}"
rm -rf "$VENV"
"$PY" -m venv "$VENV"
"$VENV/bin/python" -m pip install --upgrade "pip==26.3"
"$VENV/bin/pip" install -r requirements.txt
echo
echo "Done. Activate with:  source .venv/bin/activate"
"$VENV/bin/pip" freeze
