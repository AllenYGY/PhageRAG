#!/usr/bin/env bash
set -euo pipefail

SHARDS="${SHARDS:-4}"
PORT_BASE="${PORT_BASE:-9650}"
PID_DIR="${PID_DIR:-shards/pids}"

for i in $(seq 0 $((SHARDS - 1))); do
  port=$((PORT_BASE + i))
  shard_id="$(printf "%02d" "$i")"
  pid_file="${PID_DIR}/shard_${shard_id}.pid"
  pids=""
  if [[ -f "$pid_file" ]]; then
    pid="$(cat "$pid_file" || true)"
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      pids="$pid"
    fi
  fi
  if [[ -z "$pids" ]]; then
    pids="$(pgrep -f "lightrag-server .*--port ${port}" || true)"
  fi
  if [[ -z "$pids" ]]; then
    echo "shard ${shard_id} port=${port}: not running"
    rm -f "$pid_file"
    continue
  fi
  echo "stopping shard ${shard_id} port=${port}: ${pids}"
  kill -INT $pids || true
done

echo "sent INT to shard service(s). Check with: pgrep -af 'lightrag-server .*--port'"
