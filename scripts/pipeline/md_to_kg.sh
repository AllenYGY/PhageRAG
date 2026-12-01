#!/usr/bin/env bash
# End-to-end pipeline: Raw Markdown corpus -> Sharded LightRAG -> Cleaned Neo4j Knowledge Graph + Web API.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

INPUT_DIR=""
SHARDS=4
DATASET_ID="${LGP_DATASET_ID:-lightrag-biomedical}"
GRAPH_VERSION="clean-v1"
SHARDS_DIR="${ROOT_DIR}/shards"
PORT_BASE=9650
POLL_INTERVAL=15
SKIP_INGEST=0
PRUNE_NOISE=1
COMPOSE_PROJECT="phagerag"

usage() {
  cat <<'EOF'
Usage: ./scripts/pipeline/md_to_kg.sh [options]

End-to-end pipeline from raw Markdown files to a cleaned, published Neo4j Knowledge Graph.

Options:
  --input-dir DIR         Directory containing source .md files (required unless --skip-ingest)
  --shards N              Number of LightRAG shards (default: 4; use 8 for large corpora)
  --dataset ID            Dataset identifier (default: lightrag-biomedical)
  --graph-version VER     Graph version tag (default: clean-v1)
  --shards-dir DIR        Working directory for shard inputs/storage (default: ./shards)
  --port-base PORT        Starting port for lightrag-server shards (default: 9650)
  --poll-interval SEC     Seconds between shard ingestion status polls (default: 15)
  --skip-ingest           Skip Stage 1-2 (use existing shards/rag_storage_shard_* data)
  --no-prune              Skip kgctl prune-noise artifact cleaning
  --project NAME          Docker Compose project name (default: phagerag)
  -h, --help              Show this help message

Prerequisites:
  1. Install ingest extra: `uv sync --extra ingest` (or `pip install -e ".[ingest]"`)
  2. Copy `.env.example` to `.env` and set `LGP_NEO4J_PASSWORD`, `LLM_BINDING_API_KEY`,
     and `EMBEDDING_BINDING_API_KEY`.
  3. Docker & Docker Compose available on the host.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --input-dir) INPUT_DIR="$2"; shift 2 ;;
    --shards) SHARDS="$2"; shift 2 ;;
    --dataset) DATASET_ID="$2"; shift 2 ;;
    --graph-version) GRAPH_VERSION="$2"; shift 2 ;;
    --shards-dir) SHARDS_DIR="$2"; shift 2 ;;
    --port-base) PORT_BASE="$2"; shift 2 ;;
    --poll-interval) POLL_INTERVAL="$2"; shift 2 ;;
    --skip-ingest) SKIP_INGEST=1; shift ;;
    --no-prune) PRUNE_NOISE=0; shift ;;
    --project) COMPOSE_PROJECT="$2"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

if [[ ! -f "${ROOT_DIR}/.env" ]]; then
  echo "ERROR: .env not found. Copy .env.example to .env and configure credentials first." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1091
source "${ROOT_DIR}/.env"
set +a

PYTHON_BIN="${PYTHON_BIN:-python3}"
if [[ -x "${ROOT_DIR}/.venv/bin/python" ]]; then
  PYTHON_BIN="${ROOT_DIR}/.venv/bin/python"
  export PATH="${ROOT_DIR}/.venv/bin:${PATH}"
fi

SHARD_LIST="$(seq -f "%02g" 0 $((SHARDS - 1)) | paste -sd, -)"
ANALYSIS_VERSION="${GRAPH_VERSION}-topo"

echo "============================================================"
echo "PhageRAG End-to-End Pipeline (Markdown -> Neo4j Knowledge Graph)"
echo "  Dataset:       ${DATASET_ID}"
echo "  Graph version: ${GRAPH_VERSION}"
echo "  Shards:        ${SHARDS} (${SHARD_LIST})"
echo "  Shards dir:    ${SHARDS_DIR}"
echo "  Prune noise:   ${PRUNE_NOISE}"
echo "============================================================"

# ------------------------------------------------------------------
# Stage 1 & 2: Markdown sharding + LightRAG extraction (optional skip)
# ------------------------------------------------------------------
if [[ "$SKIP_INGEST" -eq 0 ]]; then
  if [[ -z "$INPUT_DIR" || ! -d "$INPUT_DIR" ]]; then
    echo "ERROR: --input-dir must point to an existing directory of .md files (or pass --skip-ingest)." >&2
    exit 1
  fi
  if ! command -v lightrag-server >/dev/null 2>&1; then
    echo "ERROR: 'lightrag-server' not found in PATH." >&2
    echo "Install it via: uv sync --extra ingest  (or pip install -e '.[ingest]')" >&2
    exit 1
  fi

  echo "=== [Stage 1/4] Splitting Markdown corpus into ${SHARDS} shards ==="
  "$PYTHON_BIN" "${ROOT_DIR}/scripts/ingest/prepare_lightrag_shards.py" \
    --source "$INPUT_DIR" \
    --out-prefix "${SHARDS_DIR}/input_shard" \
    --shards "$SHARDS" \
    --mode symlink

  echo "=== [Stage 2/4] Starting LightRAG shards & scanning Markdown files ==="
  SHARDS="$SHARDS" \
  PORT_BASE="$PORT_BASE" \
  INPUT_PREFIX="${SHARDS_DIR}/input_shard" \
  WORK_PREFIX="${SHARDS_DIR}/rag_storage_shard" \
  LOG_DIR="${SHARDS_DIR}/logs" \
  PID_DIR="${SHARDS_DIR}/pids" \
  bash "${ROOT_DIR}/scripts/ingest/start_lightrag_shards.sh"

  # Wait for all shard HTTP servers to become healthy
  for i in $(seq 0 $((SHARDS - 1))); do
    port=$((PORT_BASE + i))
    for _ in $(seq 1 60); do
      if curl -sf "http://127.0.0.1:${port}/health" >/dev/null 2>&1; then
        break
      fi
      sleep 1
    done
  done

  SHARDS="$SHARDS" PORT_BASE="$PORT_BASE" \
    bash "${ROOT_DIR}/scripts/ingest/scan_lightrag_shards.sh"

  echo "Waiting for LightRAG shard ingestion to finish (polling every ${POLL_INTERVAL}s)..."
  while true; do
    STATUS_OUT="$("$PYTHON_BIN" "${ROOT_DIR}/scripts/ingest/status_lightrag_shards.py" \
      --shards "$SHARDS" \
      --work-prefix "${SHARDS_DIR}/rag_storage_shard")"
    echo "$STATUS_OUT"
    read -r _ processed failed pending parsing analyzing processing total <<< "$(echo "$STATUS_OUT" | tail -n 1)"
    in_flight=$((pending + parsing + analyzing + processing))
    if [[ "$total" -gt 0 && "$in_flight" -eq 0 ]]; then
      echo "LightRAG ingestion finished: processed=${processed}, failed=${failed}, total=${total}"
      break
    fi
    sleep "$POLL_INTERVAL"
  done
else
  echo "=== [Stage 1-2/4] Skipped (--skip-ingest); using existing ${SHARDS_DIR}/rag_storage_shard_* ==="
fi

# ------------------------------------------------------------------
# Stage 3: Snapshot -> Build Ledger -> Prune Noise -> Export CSV -> Neo4j Bulk Import
# ------------------------------------------------------------------
echo "=== [Stage 3/4] Building DuckDB ledger, pruning noise, and bulk-importing Neo4j ==="
export LGP_SOURCE_ROOT="$SHARDS_DIR"
export LGP_HIERARCHY_BUNDLE="/app/var/hierarchy/${GRAPH_VERSION}"

docker compose -p "$COMPOSE_PROJECT" build api
docker compose -p "$COMPOSE_PROJECT" up --no-start neo4j api

GRAPH_VAR_VOL="${LGP_GRAPH_VAR_VOLUME:-lightrag-graph-platform_graph_var}"
NEO4J_DATA_VOL="${LGP_NEO4J_DATA_VOLUME:-lightrag-graph-platform_neo4j_data}"
NEO4J_IMG="${LGP_NEO4J_IMAGE:-neo4j:5.26.32-community}"

docker run --rm --entrypoint sh --user 0:0 \
  -v "${GRAPH_VAR_VOL}:/app/var" \
  -v "${SHARDS_DIR}:/source:ro" \
  -e "LGP_DUCKDB_MEMORY_LIMIT=${LGP_DUCKDB_MEMORY_LIMIT:-8GB}" \
  -e "LGP_DUCKDB_THREADS=${LGP_DUCKDB_THREADS:-8}" \
  lightrag-graph-platform:local -c "
set -euo pipefail
kgctl snapshot \
  --source-root /source \
  --lake /app/var/lake \
  --dataset '${DATASET_ID}' \
  --shards '${SHARD_LIST}' \
  --snapshot-id '${GRAPH_VERSION}'

kgctl build \
  '/app/var/lake/manifests/${DATASET_ID}/${GRAPH_VERSION}.json' \
  --output '/app/var/builds/${GRAPH_VERSION}' \
  --ledger /app/var/lightrag-ledger.duckdb \
  --graph-version '${GRAPH_VERSION}' \
  --min-degree 1

if [ '${PRUNE_NOISE}' -eq 1 ]; then
  kgctl prune-noise \
    --ledger /app/var/lightrag-ledger.duckdb \
    --dataset '${DATASET_ID}'
fi

python - <<'PY'
import json
from pathlib import Path
from lightrag_graph_platform.ledger import Ledger

dataset = '${DATASET_ID}'
graph_version = '${GRAPH_VERSION}'
out_dir = Path(f'/app/var/neo4j-import/{graph_version}')
with Ledger(Path('/app/var/lightrag-ledger.duckdb')) as ledger:
    paths = ledger.export_current(dataset, out_dir, graph_version, min_degree=1)
    print('Exported Neo4j CSVs:', paths)
    report_src = Path(f'/app/var/builds/{graph_version}/neo4j-import/build-report.json')
    if report_src.exists():
        report = json.loads(report_src.read_text())
        counts = ledger.current_counts(dataset, min_degree=1)
        report['counts'] = counts.model_dump()
        (out_dir / 'build-report.json').write_text(json.dumps(report, indent=2))
PY
chown -R '${LGP_RUNTIME_UID:-10001}:${LGP_RUNTIME_GID:-10001}' /app/var
"

docker compose -p "$COMPOSE_PROJECT" stop neo4j >/dev/null 2>&1 || true
docker run --rm --entrypoint sh --user 0:0 \
  -v "${NEO4J_DATA_VOL}:/data" \
  -v "${GRAPH_VAR_VOL}:/import:ro" \
  "$NEO4J_IMG" -c "
set -euo pipefail
neo4j-admin database import full \
  --nodes='/import/neo4j-import/${GRAPH_VERSION}/entities.csv' \
  --relationships='/import/neo4j-import/${GRAPH_VERSION}/relationships.csv' \
  --multiline-fields=true \
  --array-delimiter=';' \
  --overwrite-destination=true \
  neo4j
chown -R neo4j:neo4j /data
"

# ------------------------------------------------------------------
# Stage 4: Start Neo4j + API -> Schema -> Publish -> Analyze -> Hierarchy -> Verify
# ------------------------------------------------------------------
echo "=== [Stage 4/4] Publishing graph, running topology/hierarchy analytics, and starting API ==="
docker compose -p "$COMPOSE_PROJECT" up -d neo4j
for _ in $(seq 1 60); do
  st="$(docker inspect "${COMPOSE_PROJECT}-neo4j-1" --format '{{.State.Health.Status}}' 2>/dev/null || echo starting)"
  [[ "$st" == "healthy" ]] && break
  sleep 2
done

docker compose -p "$COMPOSE_PROJECT" up -d api
sleep 3

docker compose -p "$COMPOSE_PROJECT" exec -T api kgctl schema
docker compose -p "$COMPOSE_PROJECT" exec -T api kgctl state \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset "$DATASET_ID" \
  --mark-prepared-verified \
  --build-report "/app/var/neo4j-import/${GRAPH_VERSION}/build-report.json"

docker compose -p "$COMPOSE_PROJECT" exec -T api kgctl analyze \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset "$DATASET_ID" \
  --output /app/var/analytics \
  --analysis-version "$ANALYSIS_VERSION" \
  --apply-neo4j

docker compose -p "$COMPOSE_PROJECT" exec -T api kgctl hierarchy build-published \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset "$DATASET_ID" \
  --graph-version "$GRAPH_VERSION" \
  --output "/app/var/hierarchy/${GRAPH_VERSION}"

docker compose -p "$COMPOSE_PROJECT" restart api
API_PORT="${LGP_API_PORT:-9680}"
for _ in $(seq 1 30); do
  if curl -sf "http://127.0.0.1:${API_PORT}/ready"; then
    echo ""
    echo "============================================================"
    echo "PhageRAG is ready at: http://127.0.0.1:${API_PORT}/"
    echo "============================================================"
    exit 0
  fi
  sleep 1
done

echo "WARNING: API did not become ready within 30s; inspect with: docker compose -p ${COMPOSE_PROJECT} logs api" >&2
exit 1
