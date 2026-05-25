#!/usr/bin/env bash
set -e
cd "$(dirname "$0")"

if [ ! -d .venv ]; then
  echo "Creating virtualenv..."
  python3 -m venv .venv
fi

source .venv/bin/activate

if ! python -c "import AMPS, flask" >/dev/null 2>&1; then
  echo "Installing dependencies..."
  pip install -q -r requirements.txt
fi

HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-5050}"
echo
echo "AMPS Test Pack Runner: http://${HOST}:${PORT}"
echo
exec python app.py
