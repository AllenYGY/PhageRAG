#!/usr/bin/env bash
set -euo pipefail

SHARDS="${SHARDS:-4}"
PORT_BASE="${PORT_BASE:-9650}"
API_KEY="${LIGHTRAG_API_KEY:-${API_KEY:-}}"
WAIT_HEALTH="${WAIT_HEALTH:-1}"

if [[ -z "$API_KEY" && -f .env ]]; then
  API_KEY="$(awk -F= '/^LIGHTRAG_API_KEY=/{print $2; exit}' .env)"
fi

for i in $(seq 0 $((SHARDS - 1))); do
  port=$((PORT_BASE + i))
  if [[ "$WAIT_HEALTH" == "1" ]]; then
    ok=0
    for _ in $(seq 1 90); do
      if curl -s --max-time 2 "http://localhost:${port}/health" \
        -H "X-API-Key:${API_KEY}" >/dev/null; then
        ok=1
        break
      fi
      sleep 2
    done
    if [[ "$ok" != "1" ]]; then
      echo "shard $(printf "%02d" "$i") port=${port}: health timeout" >&2
      continue
    fi
  fi
  echo "scan shard $(printf "%02d" "$i") on port ${port}"
  curl -s -X POST "http://localhost:${port}/documents/scan" \
    -H "X-API-Key:${API_KEY}" \
    && echo
done
