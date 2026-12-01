# PhageRAG Knowledge Graph Platform

**PhageRAG** converts sharded upstream LightRAG NetworkX knowledge graphs (8 biomedical/bacteriophage literature shards) into a rebuildable, incrementally syncable, evidence-traceable **Neo4j global query graph**, paired with a **React + Sigma.js** interactive workbench and an optimized **multi-shard LightRAG query gateway** (supporting SSE streaming, single-pass keyword broadcast, concurrency control, and response caching).

Upstream LightRAG shard storage remains read-only and untouched; PhageRAG serves as an independent query, visualization, evidence-verification, and RAG orchestration layer.

---

## Key Capabilities

- **Immutable Shard Snapshots & Streaming ETL**: SHA-256-verified snapshots covering GraphML graphs, entity/relation source indices, text chunks, full documents, document status, and optional entity vector stores. Streaming GraphML parsing avoids full-graph memory loads (`nx.read_graphml()`).
- **Deterministic Merge & Artifact Noise Pruning**: Exact raw-ID merging with deterministic undirected `edge_key`, full cross-shard provenance retention, DuckDB provenance ledger, conflict CSV exports, and `kgctl prune-noise` to filter non-domain document artifacts (`Figure/Table` labels, MinerU pipeline leaks, raw paths/filenames).
- **Neo4j Global Graph & Offline Topology Analytics**: Fast `neo4j-admin` bulk import, full key-by-key verification (`kgctl verify --neo4j` / `kgctl state`), offline WCC, K-core, and Leiden community detection (`igraph`) with fixed layout coordinates and multi-level hierarchy bundles (`kgctl hierarchy build-published`).
- **Multi-Shard RAG Gateway (`scripts/gateway/`)**:
  - Concurrent fan-out across up to 8 LightRAG shards with real shard ID reporting.
  - **Single-pass keyword extraction** broadcast (`hl_keywords` / `ll_keywords`) to eliminate redundant per-shard LLM calls.
  - End-to-end **SSE streaming** (`POST /api/rag/query/stream`), bounded concurrency semaphore (`GATEWAY_MAX_CONCURRENT_QUERIES`), and 300s TTL response cache.
  - Auto-RAM shard launcher (`scripts/gateway/start_shards_auto.sh`) that scales mounted shards to available host memory.
- **Interactive Web Workbench (`frontend/`)**:
  - **RAG Q&A**: Streaming Markdown answers with inline citation badges, linked knowledge-graph entities, and a right-side slide-over **Source Document Markdown Viewer** (`GET /api/documents/lookup` & `/api/documents/assets`).
  - **Query Subgraph**: Question-driven bounded 1–2 hop subgraph (up to 50 nodes, 100 edges) with side-by-side Nodes/Relationships tables and entity search.
  - **Components Workbench**: Master-detail split explorer with size presets (`Medium islands 10–100`, `All incl. giant`, `Small clusters 3–9`, `Pairs 2`), shape badges, and `2-core skeleton` exploration.
  - **Hierarchy & Overview**: Multi-level drill-down from connected components to communities and leaf entities, with `<SEP>` and Markdown rendering across entity/edge descriptions and evidence cards.
- **Hybrid Search & Safe API Boundaries**: Parameterized Cypher queries (never exposing raw Cypher), weighted reciprocal-rank fusion (RRF) across exact ID/name, approved aliases, Neo4j full-text, and optional vector search, plus per-client rate limiting and server-side query timeouts.
- **MCP Integration**: Exposes 7 read-only MCP tools (`rag_query`, `search_entities`, `query_subgraph`, `get_entity_evidence`, `get_document`, `browse_hierarchy`, `graph_topology`) via [domain-kg](https://github.com/AllenYGY/domain-kg) standalone Streamable HTTP mode.

---

## Repository Layout

```text
src/lightrag_graph_platform/   Snapshots, streaming ETL, DuckDB ledger, Neo4j store, FastAPI API, analytics, CLI
frontend/                      React 19 + Sigma.js 4 + Graphology interactive workbench
scripts/pipeline/              End-to-end Markdown -> LightRAG -> cleaned Neo4j KG pipeline script
scripts/ingest/                Upstream LightRAG 8-shard deduplication, ingestion, scan, and retry scripts
scripts/gateway/               Optimized multi-shard RAG query gateway (SSE + cache) & auto-RAM shard launcher
scripts/deployment/            Container healthcheck, var-init, alias recovery, and benchmark scripts
tests/                         Unit, replay, budget, and API contract tests
docs/                          Architecture, data contracts, migration, recovery, and evaluation runbooks
compose.yaml                   Single-host Neo4j Community + FastAPI deployment
var/                           Local runtime data (gitignored)
```

---

## Local Verification

```bash
uv sync --dev
uv run pytest -q
uv run ruff check .
uv run mypy src tests
npm --prefix frontend ci
npm --prefix frontend test
npm --prefix frontend run build
```

---

## Quick Start (Local / Docker Compose)

Copy `.env.example` to `.env`, set `LGP_NEO4J_PASSWORD`, and start Neo4j:

```bash
cp .env.example .env
docker compose up -d neo4j
```

To run the API locally on the host, set `LGP_NEO4J_URI=bolt://127.0.0.1:7687` in `.env` and run:

```bash
uv run kgctl schema
uv run kgctl serve --host 127.0.0.1 --port 9680
```

For production containerized deployment, no host Python installation is required. The `api` image bundles both the FastAPI backend and the compiled frontend (`0.0.0.0:9680` inside the container, published to `127.0.0.1:${LGP_API_PORT:-9680}` on the host).

---

## End-to-End Pipeline (`Markdown → Knowledge Graph`)

To go from a folder of raw `.md` papers all the way to a cleaned, published Neo4j Knowledge Graph and Web UI in one command:

```bash
# 1. Install PhageRAG + upstream LightRAG ingestion dependencies (lightrag-hku[api], openai)
uv sync --extra ingest
# (or: pip install -e ".[ingest]")

# 2. Configure Neo4j password and LLM/Embedding API keys in .env
cp .env.example .env

# 3. Run the full pipeline (Markdown -> LightRAG shards -> prune-noise -> Neo4j -> analytics -> Web API)
./scripts/pipeline/md_to_kg.sh \
  --input-dir /path/to/markdown_papers \
  --shards 4 \
  --graph-version clean-v1
```

If you already have populated LightRAG shards under `./shards/rag_storage_shard_*`, pass `--skip-ingest` to jump straight to the Neo4j graph build, noise cleaning, and analytics stages.

---

## Graph Build & Ingestion Pipeline

The workflow below snapshots upstream LightRAG shards, builds the DuckDB provenance ledger, prunes document-artifact noise, bulk-imports into Neo4j, runs offline topology/hierarchy analytics, and publishes the verified graph state.

```bash
export LGP_NEO4J_PASSWORD='replace-with-real-password'

docker compose build api

# 1. Create immutable shard snapshot (use --shards 06 for pilot, or 00,01,02,03,04,05,06,07 for full)
docker compose run --rm --no-deps api \
  snapshot \
  --source-root /source \
  --lake /app/var/lake \
  --dataset lightrag-biomedical \
  --shards 00,01,02,03,04,05,06,07 \
  --snapshot-id full-00-07-clean-v1

# 2. Build Parquet, DuckDB ledger, and Neo4j CSVs (--min-degree 1 excludes isolated nodes)
docker compose run --rm --no-deps api \
  build /app/var/lake/manifests/lightrag-biomedical/full-00-07-clean-v1.json \
  --output /app/var/builds/full-00-07-clean-v1 \
  --ledger /app/var/lightrag-ledger.duckdb \
  --graph-version full-00-07-clean-v1 \
  --min-degree 1

# 3. Optional: prune document-artifact / pipeline-leakage noise from the ledger
docker compose run --rm --no-deps api \
  prune-noise \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical
```

### Bulk Import into Neo4j & Publish

Initial bulk import must target a fresh Neo4j data volume. Neo4j 5.26 uses `;` as the array delimiter (`embedding:double[]`), which the exporter writes automatically.

```bash
docker compose stop neo4j
docker compose run --rm --no-deps --entrypoint neo4j-admin neo4j \
  database import full \
  --nodes=/import/builds/full-00-07-clean-v1/neo4j-import/entities.csv \
  --relationships=/import/builds/full-00-07-clean-v1/neo4j-import/relationships.csv \
  --multiline-fields=true \
  --array-delimiter=';' \
  --overwrite-destination=true \
  neo4j
docker compose up -d
```

Initialize schema constraints/indexes, verify and publish `GraphState`, and build topology + hierarchy bundles:

```bash
docker compose exec -T api kgctl schema
docker compose exec -T api kgctl state \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --mark-prepared-verified \
  --build-report /app/var/builds/full-00-07-clean-v1/neo4j-import/build-report.json
docker compose exec -T api kgctl analyze \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --output /app/var/analytics \
  --analysis-version full-00-07-clean-topo-v1 \
  --apply-neo4j
docker compose exec -T api kgctl hierarchy build-published \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --graph-version full-00-07-clean-v1 \
  --output /app/var/hierarchy/full-00-07-clean-v1
```

### Optional Semantic Vector Search

Hybrid semantic search is disabled by default. To enable it, pass `--vector-store entities-XX=/source/rag_storage_shard_XX/vdb_entities.json` during `kgctl snapshot` (after verifying consistent model, dimension, and normalization across shards via `kgctl inspect-vectors`), and configure an OpenAI-compatible embedding service in `.env`:

```dotenv
LGP_SEMANTIC_SEARCH_ENABLED=true
LGP_EMBEDDING_ENDPOINT=<openai-compatible-base-url>
LGP_EMBEDDING_MODEL=text-embedding-v4
LGP_EMBEDDING_DIMENSION=1024
LGP_EMBEDDING_API_KEY=<secret>
LGP_EMBEDDING_SEND_DIMENSION=false
LGP_EMBEDDING_INDEX_NAME=entity_embeddings
LGP_EMBEDDING_SEARCH_TOP_K=100
```

If semantic search is enabled without a reachable embedding endpoint, `/ready` returns `503` while search endpoints gracefully degrade to exact, alias, and full-text channels with a warning.

---

## Multi-Shard RAG Gateway

`scripts/gateway/rag_query_gateway.py` fans out LightRAG queries across all mounted shards (1 to 8) and synthesizes a unified answer with deduplicated references and linked entities.

```bash
# Example: connect to 8 local LightRAG shards on ports 9650–9657
GATEWAY_HOST=0.0.0.0 \
GATEWAY_PORT=9661 \
GATEWAY_SHARDS=8 \
GATEWAY_PORT_BASE=9650 \
GATEWAY_SINGLE_PASS_KEYWORDS=true \
GATEWAY_MAX_CONCURRENT_QUERIES=16 \
GATEWAY_CACHE_TTL_SECONDS=300 \
python scripts/gateway/rag_query_gateway.py
```

Point the PhageRAG API at the gateway via `LGP_RAG_GATEWAY_URL` (e.g., `http://host.docker.internal:9661`).

---

## CLI Reference (`kgctl`)

| Command | Description |
|---|---|
| `kgctl snapshot` | Create an immutable, SHA-256-verified shard snapshot (optionally including `--vector-store`) |
| `kgctl verify --manifest` | Re-verify snapshot integrity |
| `kgctl build` | Build Parquet files, entity vectors, DuckDB ledger, conflict CSVs, and Neo4j import CSVs |
| `kgctl prune-noise` | Prune document-artifact and pipeline-leakage entities from the ledger |
| `kgctl verify --neo4j` | Verify Neo4j node/edge counts and properties against the DuckDB ledger |
| `kgctl sync` | Replay pending `FULL_SNAPSHOT` diffs into Neo4j |
| `kgctl state` | Verify counts and publish `GraphState` |
| `kgctl analyze` | Compute offline WCC, K-core, Leiden communities, and aggregate topology |
| `kgctl hierarchy build-published` | Build a version-bound offline hierarchy bundle for the published graph |
| `kgctl hierarchy freeze` / `build` | Freeze single-shard inputs and build experimental hierarchy bundles |
| `kgctl alias` | Write aliases directly to the ledger and sync to Neo4j |
| `kgctl generate-eval` / `evaluate` | Generate deterministic search benchmarks and score API retrieval |
| `kgctl evaluate-rag` | Run offline R0–R3 retrieval evaluation on frozen inputs |
| `kgctl community-reports validate` | Validate version-bound, evidence-grounded community report bundles |
| `kgctl scale validate` | Validate 00–07 full-scale, synthetic `shard-08` replay, and rollback reports |
| `kgctl release-gate` | Verify component versions, config hashes, evidence freshness, and release targets |
| `kgctl inspect-vectors` | Inspect LightRAG NanoVectorDB entity vector stores |
| `kgctl serve` | Launch the FastAPI server and static frontend |

---

## API Overview & Budgets

| Endpoint | Limits / Notes |
|---|---|
| `POST /api/rag/query` & `/api/rag/query/stream` | Multi-shard LightRAG Q&A (JSON or SSE stream) with linked entities and citations |
| `GET /api/rag/health` | Reports live mounted shard count and per-shard latency |
| `GET /api/documents/lookup` & `/api/documents/assets` | Reconstructed full Markdown source document viewer and local figure assets |
| `GET /api/entities/search` | Max 300-char query, up to 100 results (`?profile=true` for per-stage timing) |
| `GET /api/entities/{id}/neighbors` | Up to 100 per page, stable cursor pagination |
| `GET /api/entities/{id}/evidence` | Paginated source-chunk evidence for an entity |
| `GET /api/query-subgraph` | Bounded to 50 nodes, 100 edges, max 2 hops |
| `GET /api/graph/topology` | Global graph counts, degree buckets, k-core, and per-shard stats |
| `GET /api/graph/components/cursor` & `/api/graph/components/{id}` | Cursor-paginated components (up to 1,000 nodes / 2,500 edges per component) |
| `GET /api/graph/core` | 2-core skeleton (up to 1,000 nodes / 2,500 edges) |
| `GET /api/graph/communities/{id}` | Version-bound community subgraph (up to 1,000 nodes / 2,500 edges) |
| `GET /api/graph/path` | Shortest path up to 3 hops |
| `GET /api/hierarchy` & `/api/hierarchy/{node_id}/children` | Read-only hierarchy drill-down (up to 100 items per page) |
| `GET /live`, `/health`, `/ready`, `/metrics` | Liveness, readiness gate, and Prometheus metrics |

### Security & Rate Limiting
- All graph queries use fixed parameterized Cypher bounded by `LGP_QUERY_TIMEOUT_SECONDS`.
- Optional `LGP_READ_TOKEN` protects `GET /metrics` and `GET /api/*` (`Authorization: Bearer <token>` or `X-Read-Token`).
- Optional `LGP_ADMIN_TOKEN` protects write endpoints (`POST /api/aliases`, `POST /api/quality/entities/{id}/review`); write routes return `503` when unset.
- Default HTTP limits: 20s request deadline (higher for RAG proxy) and 240 requests/minute per client (`/live`, `/health`, `/ready` are exempt).

---

## Documentation

- [Architecture](docs/architecture.md)
- [Data Contract](docs/data_contract.md)
- [Migration Runbook](docs/migration_runbook.md)
- [Recovery Runbook](docs/recovery_runbook.md)
- [R0–R3 Offline Evaluation](docs/experiments/r0_r3/README.md)
- [Community Reports Contract](docs/community_reports.md)
- [Scale Validation & Release Evidence](docs/scale_validation.md)
- [V2/V3 Knowledge Explorer](docs/explorer.md)

---

## Known Limitations

- Synchronization uses `FULL_SNAPSHOT` replay; incremental `DELTA_EVENTS` streaming is not yet implemented.
- The DuckDB provenance ledger is single-writer; concurrent multi-writer workloads require migrating the ledger to PostgreSQL.
- WCC, K-core, and Leiden analytics run offline via `igraph` rather than Neo4j GDS.
- Aliases are modeled as separate `EntityAlias` nodes without physically merging raw entities (e.g., `E. coli` and `Escherichia coli` remain distinct).
- Entity review/quarantine metadata is stored in Neo4j rather than exported in fact-layer CSVs; rebuilding from a fresh manifest requires restoring from a Neo4j backup or re-applying reviews.
