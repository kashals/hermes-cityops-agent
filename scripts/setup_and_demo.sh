#!/usr/bin/env bash
set -euo pipefail

if [ ! -f ".env" ]; then
  echo "Missing .env file. Copy .env.example to .env and set GEMINI_API_KEY (or another supported key)." >&2
  exit 1
fi

echo "Building and starting cityops-mcp and Hermes Agent containers..."
docker compose up -d --build

echo "Waiting for cityops-mcp healthcheck..."
for _ in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:8000/health >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

echo "Running scripted multi-session Hermes Agent demo..."
python3 scripts/run_multi_session_demo.py --mode docker