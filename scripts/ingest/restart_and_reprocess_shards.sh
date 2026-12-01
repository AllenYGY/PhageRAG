#!/usr/bin/env bash
set -euo pipefail

SHARDS="${SHARDS:-8}"
PORT_BASE="${PORT_BASE:-9650}"
API_KEY="${LIGHTRAG_API_KEY:-040301YJY}"
HEALTH_TIMEOUT_SECONDS="${HEALTH_TIMEOUT_SECONDS:-900}"
HEALTH_INTERVAL_SECONDS="${HEALTH_INTERVAL_SECONDS:-5}"

cd "$(dirname "$0")/.."

echo "[1/5] stopping existing shard services"
mapfile -t old_pids < <(pgrep -f 'lightrag-server --input-dir shards/input_shard' || true)
if (( ${#old_pids[@]} > 0 )); then
  printf '  stopping pids: %s\n' "${old_pids[*]}"
  kill "${old_pids[@]}" 2>/dev/null || true
  sleep 5
  mapfile -t old_pids < <(pgrep -f 'lightrag-server --input-dir shards/input_shard' || true)
  if (( ${#old_pids[@]} > 0 )); then
    printf '  force stopping pids: %s\n' "${old_pids[*]}"
    kill -9 "${old_pids[@]}" 2>/dev/null || true
  fi
fi
rm -f shards/pids/shard_*.pid

echo "[2/5] starting ${SHARDS} shard services from port ${PORT_BASE}"
SHARDS="$SHARDS" PORT_BASE="$PORT_BASE" bash scripts/start_lightrag_shards.sh

echo "[3/5] waiting for shard health checks"
deadline=$((SECONDS + HEALTH_TIMEOUT_SECONDS))
for i in $(seq 0 $((SHARDS - 1))); do
  port=$((PORT_BASE + i))
  shard_id="$(printf "%02d" "$i")"
  printf "  shard_%s port %s: " "$shard_id" "$port"

  while true; do
    if curl -fsS "http://localhost:${port}/health" >/dev/null 2>&1; then
      echo "ready"
      break
    fi

    if (( SECONDS >= deadline )); then
      echo "timeout"
      echo "Health check timed out after ${HEALTH_TIMEOUT_SECONDS}s. Check shards/logs/shard_${shard_id}.log" >&2
      exit 1
    fi

    sleep "$HEALTH_INTERVAL_SECONDS"
  done
done

echo "[4/5] triggering failed/pending reprocessing"
for i in $(seq 0 $((SHARDS - 1))); do
  port=$((PORT_BASE + i))
  shard_id="$(printf "%02d" "$i")"
  printf "  shard_%s port %s: " "$shard_id" "$port"
  curl -fsS -X POST "http://localhost:${port}/documents/reprocess_failed" \
    -H "X-API-Key:${API_KEY}"
  echo
done

echo "[5/5] current shard status"
python scripts/status_lightrag_shards.py --shards "$SHARDS"

echo
echo "ETA command:"
echo "  python scripts/estimate_lightrag_shards_eta.py --shards ${SHARDS} --interval 60"
