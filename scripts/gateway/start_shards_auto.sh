#!/usr/bin/env bash
# Auto-size and sequentially launch LightRAG shards based on available host RAM,
# then start rag_query_gateway.py with only the mounted shards.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LLM_BIN="${LLM_BIN:-/home/zczhao/anaconda3/envs/LLM/bin}"
PORT_BASE="${PORT_BASE:-9650}"
GATEWAY_PORT="${GATEWAY_PORT:-9660}"
SHARD_STEADY_GB="${SHARD_STEADY_GB:-12}"
HEADROOM_GB="${HEADROOM_GB:-26}"
PROXY_URL="${PROXY_URL:-http://127.0.0.1:7890}"

mkdir -p "${REPO_ROOT}/shards/logs" "${REPO_ROOT}/shards/pids"

# Discover all available shard directories on disk (e.g. 00 01 ... 07)
AVAILABLE_SHARDS=()
for dir in "${REPO_ROOT}"/shards/rag_storage_shard_*; do
  [ -d "$dir" ] || continue
  sid="${dir##*rag_storage_shard_}"
  AVAILABLE_SHARDS+=("$sid")
done

if [ "${#AVAILABLE_SHARDS[@]}" -eq 0 ]; then
  echo "No rag_storage_shard_* directories found under ${REPO_ROOT}/shards" >&2
  exit 1
fi

# Detect already-running shards and current MemAvailable
MEM_AVAIL_MB=$(awk '/MemAvailable:/ {print int($2/1024)}' /proc/meminfo)
MEM_AVAIL_GB=$((MEM_AVAIL_MB / 1024))

RUNNING_SHARDS=()
for sid in "${AVAILABLE_SHARDS[@]}"; do
  port=$((PORT_BASE + 10#$sid))
  if curl -fsS --noproxy "*" --max-time 2 "http://127.0.0.1:${port}/health" >/dev/null 2>&1; then
    RUNNING_SHARDS+=("$sid")
  fi
done

# Compute how many additional shards can safely boot sequentially
EXTRA_CAPACITY=$(( (MEM_AVAIL_GB - HEADROOM_GB) / SHARD_STEADY_GB ))
if [ "$EXTRA_CAPACITY" -lt 0 ]; then
  EXTRA_CAPACITY=0
fi
TARGET_COUNT=$(( ${#RUNNING_SHARDS[@]} + EXTRA_CAPACITY ))
if [ "$TARGET_COUNT" -lt 1 ]; then
  TARGET_COUNT=1
fi
if [ "$TARGET_COUNT" -gt "${#AVAILABLE_SHARDS[@]}" ]; then
  TARGET_COUNT="${#AVAILABLE_SHARDS[@]}"
fi
if [ -n "${MAX_SHARDS_CAP:-}" ] && [ "$TARGET_COUNT" -gt "$MAX_SHARDS_CAP" ]; then
  TARGET_COUNT="$MAX_SHARDS_CAP"
fi

echo "Host MemAvailable=${MEM_AVAIL_GB}GiB, already_running=${#RUNNING_SHARDS[@]}, target_mounted=${TARGET_COUNT}/${#AVAILABLE_SHARDS[@]}"

MOUNTED_URLS=()
for sid in "${RUNNING_SHARDS[@]}"; do
  port=$((PORT_BASE + 10#$sid))
  MOUNTED_URLS+=("${sid}=http://127.0.0.1:${port}")
done

for sid in "${AVAILABLE_SHARDS[@]}"; do
  if [ "${#MOUNTED_URLS[@]}" -ge "$TARGET_COUNT" ]; then
    break
  fi
  port=$((PORT_BASE + 10#$sid))
  if curl -fsS --noproxy "*" --max-time 2 "http://127.0.0.1:${port}/health" >/dev/null 2>&1; then
    continue
  fi
  echo "Starting shard_${sid} sequentially on port ${port}..."
  nohup env \
    HOST=0.0.0.0 \
    HTTP_PROXY="${PROXY_URL}" \
    HTTPS_PROXY="${PROXY_URL}" \
    NO_PROXY=127.0.0.1,localhost \
    PATH="${LLM_BIN}:/usr/bin:/bin" \
    HOME="${HOME}" \
    "${LLM_BIN}/lightrag-server" \
    --host 0.0.0.0 \
    --port "${port}" \
    --input-dir "${REPO_ROOT}/shards/input_shard_${sid}" \
    --working-dir "${REPO_ROOT}/shards/rag_storage_shard_${sid}" \
    >> "${REPO_ROOT}/shards/logs/shard_${sid}.log" 2>&1 < /dev/null &
  pid=$!
  echo "$pid" > "${REPO_ROOT}/shards/pids/shard_${sid}.pid"
  ready=0
  for _ in $(seq 1 90); do
    if curl -fsS --noproxy "*" --max-time 3 "http://127.0.0.1:${port}/health" >/dev/null 2>&1; then
      ready=1
      break
    fi
    kill -0 "$pid" 2>/dev/null || break
    sleep 5
  done
  if [ "$ready" -eq 1 ]; then
    echo "shard_${sid} (port ${port}) is healthy."
    MOUNTED_URLS+=("${sid}=http://127.0.0.1:${port}")
  else
    echo "Warning: shard_${sid} failed to become healthy; skipping." >&2
  fi
done

SHARD_URL_CSV=$(IFS=,; echo "${MOUNTED_URLS[*]}")
echo "Starting rag_query_gateway on port ${GATEWAY_PORT} with GATEWAY_SHARD_URLS=${SHARD_URL_CSV}"

if [ -f "${REPO_ROOT}/shards/pids/rag_query_gateway.pid" ]; then
  OLD_PID=$(cat "${REPO_ROOT}/shards/pids/rag_query_gateway.pid" || true)
  if [ -n "$OLD_PID" ] && kill -0 "$OLD_PID" 2>/dev/null; then
    kill "$OLD_PID" || true
    sleep 1
  fi
fi

nohup env \
  GATEWAY_HOST=0.0.0.0 \
  GATEWAY_PORT="${GATEWAY_PORT}" \
  GATEWAY_SHARD_URLS="${SHARD_URL_CSV}" \
  HTTP_PROXY="${PROXY_URL}" \
  HTTPS_PROXY="${PROXY_URL}" \
  NO_PROXY=127.0.0.1,localhost \
  PATH="${LLM_BIN}:/usr/bin:/bin" \
  HOME="${HOME}" \
  "${LLM_BIN}/python" "${REPO_ROOT}/scripts/rag_query_gateway.py" \
  >> "${REPO_ROOT}/shards/logs/rag_query_gateway.log" 2>&1 < /dev/null &
echo $! > "${REPO_ROOT}/shards/pids/rag_query_gateway.pid"
sleep 2
curl -fsS --noproxy "*" "http://127.0.0.1:${GATEWAY_PORT}/health" && echo ""
