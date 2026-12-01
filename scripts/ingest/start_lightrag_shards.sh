#!/usr/bin/env bash
set -euo pipefail

SHARDS="${SHARDS:-8}"
PORT_BASE="${PORT_BASE:-9650}"
INPUT_PREFIX="${INPUT_PREFIX:-shards/input_shard}"
WORK_PREFIX="${WORK_PREFIX:-shards/rag_storage_shard}"
LOG_DIR="${LOG_DIR:-shards/logs}"
PID_DIR="${PID_DIR:-shards/pids}"

mkdir -p "$LOG_DIR"
mkdir -p "$PID_DIR"

for i in $(seq 0 $((SHARDS - 1))); do
  shard_id="$(printf "%02d" "$i")"
  input_dir="${INPUT_PREFIX}_${shard_id}"
  work_dir="${WORK_PREFIX}_${shard_id}"
  port=$((PORT_BASE + i))
  log_file="${LOG_DIR}/shard_${shard_id}.log"
  pid_file="${PID_DIR}/shard_${shard_id}.pid"

  if [[ ! -d "$input_dir" ]]; then
    echo "missing input dir: $input_dir" >&2
    exit 1
  fi

  mkdir -p "$work_dir"
  if [[ -f "$pid_file" ]]; then
    old_pid="$(cat "$pid_file" || true)"
    if [[ -n "$old_pid" ]] && kill -0 "$old_pid" 2>/dev/null; then
      echo "shard ${shard_id} already running: pid=${old_pid} port=${port}"
      continue
    fi
  fi

  echo "starting shard ${shard_id}: port=${port} input=${input_dir} work=${work_dir}"
  nohup bash -c '
    export MAX_ASYNC="$1"
    export MAX_PARALLEL_INSERT="$2"
    export EMBEDDING_FUNC_MAX_ASYNC="$3"
    export EMBEDDING_BATCH_NUM="$4"
    export CHUNK_SIZE="$5"
    export CHUNK_OVERLAP_SIZE="$6"
    export FORCE_LLM_SUMMARY_ON_MERGE="$7"
    export SUMMARY_MAX_TOKENS="$8"
    export SOURCE_IDS_LIMIT_METHOD="$9"
    shift 9
    export MAX_SOURCE_IDS_PER_ENTITY="$1"
    export MAX_SOURCE_IDS_PER_RELATION="$2"
    export MAX_FILE_PATHS="$3"
    export LLM_TIMEOUT="$4"
    export EMBEDDING_TIMEOUT="$5"
    shift 5
    exec lightrag-server --input-dir "$1" --working-dir "$2" --port "$3"
  ' _ \
    "${MAX_ASYNC:-6}" \
    "${MAX_PARALLEL_INSERT:-2}" \
    "${EMBEDDING_FUNC_MAX_ASYNC:-1}" \
    "${EMBEDDING_BATCH_NUM:-1}" \
    "${CHUNK_SIZE:-2400}" \
    "${CHUNK_OVERLAP_SIZE:-100}" \
    "${FORCE_LLM_SUMMARY_ON_MERGE:-32}" \
    "${SUMMARY_MAX_TOKENS:-2400}" \
    "${SOURCE_IDS_LIMIT_METHOD:-KEEP}" \
    "${MAX_SOURCE_IDS_PER_ENTITY:-100}" \
    "${MAX_SOURCE_IDS_PER_RELATION:-100}" \
    "${MAX_FILE_PATHS:-50}" \
    "${LLM_TIMEOUT:-300}" \
    "${EMBEDDING_TIMEOUT:-600}" \
    "$input_dir" \
    "$work_dir" \
    "$port" \
    > "$log_file" 2>&1 < /dev/null &
  echo "$!" > "$pid_file"
done

echo "started ${SHARDS} shard service(s); logs in ${LOG_DIR}; pids in ${PID_DIR}"
