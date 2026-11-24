# PhageRAG 知识图谱平台

PhageRAG 把现有 8 个上游 LightRAG NetworkX 分片转换为一个可重建、可增量同步、可追溯证据的 Neo4j 全局查询图，并提供 React + Sigma.js 浏览界面。现有 `/home/zczhao/LightRAG-main` 保持原有职责，源文件只读，平台不直接把 LightRAG 的正式存储切到 `Neo4JStorage`。

## 已实现范围

- 不可变分片快照，覆盖 GraphML、实体来源、关系来源、文本块、完整文档、文档状态和可选实体向量库。
- 流式 GraphML 解析，避免对单个分片使用 `nx.read_graphml()` 全图加载。
- 原始 ID 精确合并，无向边采用确定性 `edge_key`，跨分片出现记录完整保留。
- DuckDB provenance ledger、属性冲突导出、快照 Diff、可重放变更批次和断点恢复。
- Neo4j 首次 CSV 导入、全量计数核验、幂等批量同步和发布状态。
- 精确 ID/名称、已审核 Alias、Neo4j 全文和可选向量召回，并使用加权 reciprocal-rank fusion（RRF）融合。
- 实体详情、来源分片、邻居分组、稳定游标分页、受限路径和原文证据接口。
- 离线 WCC、K-core、Leiden、代表实体、版本化聚合图和固定坐标。
- Global Overview、Core、Small Components、Isolated Audit、实体局部展开和证据面板。
- 已配置同版离线产物的部署可进入「层级浏览 / Hierarchy」，从连通分量逐层下钻至社区和成员，再打开实体及原文证据。
- V2 社区报告可展示证据绑定标题、claim、逐字原文片段、证据链接和版本状态；证据不足时显式弃权，不展示未校验文本。
- V3「查询子图 / Query」从相关实体出发构建最多 50 节点、100 边、2 跳的版本一致子图。
- 离线 R0–R3 评测器支持冻结 Chunk/Entity/Relationship/Community 候选、统一预算、外部版本绑定 R0 结果、聚类 bootstrap 门禁和产物哈希。
- `/api/entities/search?profile=true` 可按需返回服务端分阶段耗时，用于精确搜索诊断。
- `kgctl scale validate` 校验 00–07 全量报告、合成 `shard-08` 幂等重放、删除/恢复语义、回滚版本恢复和语义投影重建；发布门禁可直接重跑三类原始报告，或消费受控的校验结果文件。
- 参数化查询、12 秒默认服务端超时、节点和边预算，不向浏览器暴露任意 Cypher。

混合搜索默认关闭。启用后，查询同时使用精确 ID/名称、审核通过的 Alias、全文索引和 Neo4j 向量索引，并按不同召回通道的排名进行加权 RRF；当前没有 LLM reranker。现有 LightRAG 向量库在 `snapshot --vector-store` 时被复制为不可变快照，`build` 再生成 `entity-vectors.parquet` 并将实体向量写入导出数据。只有确认各分片的模型、维度和向量归一化一致后才能启用语义查询。

## 目录

```text
src/lightrag_graph_platform/   快照、ETL、台账、Neo4j、API、分析和 CLI
frontend/                     React 19 + Sigma.js 4 + Graphology
tests/                        单元、回放、预算和 API 契约测试
docs/                         架构、数据契约、迁移和恢复手册
compose.yaml                  单机 Neo4j Community + FastAPI
var/                          本地运行数据，不纳入版本控制
```

## 本地验证

```bash
uv sync --dev
uv run pytest -q
uv run ruff check .
uv run mypy src tests
npm --prefix frontend ci
npm --prefix frontend test
npm --prefix frontend run build
```

## 本地启动

先复制 `.env.example` 为 `.env` 并设置密码，然后启动 Neo4j。

```bash
cp .env.example .env
docker compose up -d neo4j
```

如果要使用本地 Python 服务，在 `.env` 中将 `LGP_NEO4J_URI` 设为 `bolt://127.0.0.1:7687`，然后在宿主机运行以下命令。

```bash
uv run kgctl schema
uv run kgctl serve --host 127.0.0.1 --port 9680
```

生产容器不需要在宿主机安装 Python。Compose 中的 API 镜像包含后端和构建后的前端，容器内部监听 `0.0.0.0:9680`，宿主机端口只发布到 `127.0.0.1:9680`。

## 数据构建流程

以下命令在平台项目目录执行。首次试验只使用 `06` 分片，验收通过后再加入其余分片。

```bash
export LGP_NEO4J_PASSWORD='replace-with-real-password'

docker compose build api

docker compose run --rm --no-deps api \
  inspect-vectors /source/rag_storage_shard_06/vdb_entities.json \
  --scan-count \
  --expected-dimension 1024

docker compose run --rm --no-deps api \
  snapshot \
  --source-root /source \
  --lake /app/var/lake \
  --dataset lightrag-biomedical \
  --shards 06 \
  --vector-store entities-06=/source/rag_storage_shard_06/vdb_entities.json \
  --vector-model text-embedding-v4 \
  --vector-model-version '<verified-version>'

MANIFEST="$(docker compose run --rm --no-deps --entrypoint sh api -c \
  'find /app/var/lake/manifests/lightrag-biomedical -type f -name "*.json" \
  -printf "%T@ %p\n" | sort -n | tail -1 | cut -d" " -f2-')"
docker compose run --rm --no-deps api \
  build "$MANIFEST" \
  --output /app/var/graph-build \
  --ledger /app/var/lightrag-ledger.duckdb

docker compose run --rm --no-deps api \
  verify \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical
```

`build` 输出 `graph-build/neo4j-import/entities.csv`、`aliases.csv`、`relationships.csv`、冲突 CSV、`build-report.json` 和 `graph-build/staging/<snapshot>/shard-<id>/entity-vectors.parquet`，并在 ledger 中登记一个 `prepared` 图版本。`entities.csv` 包含 `embedding:double[]`；`aliases.csv` 包含所有审核通过的 `EntityAlias` 节点，`relationships.csv` 同时包含 `RELATED_TO` 和审核通过的 `HAS_ALIAS` 关系。存在待导入或待同步的 `prepared` 版本时，`build` 会拒绝覆盖成另一个 `graph_version`。重复构建同一版本不会生成空变更批次。

Neo4j 5.26 的数组字段使用分号分隔，例如 `0.1;0.2;0.3`。导出器已按该格式写入
`embedding:double[]`；导入命令可显式保留 `--array-delimiter=';'`。

向量库名称或源路径必须含独立的两位分片号，例如 `entities-06=...`，或使用 `/rag_storage_shard_06/...` 这样的路径。平台先检查源路径、再检查名称，并用 `(?:^|[-_/])(\d{2})(?:[-_/.]|$)` 的第一处匹配推断分片；推断出的分片必须包含在本次 Manifest 中。省略 `--vector-store` 时仍可构建图和执行精确/Alias/全文搜索，但实体没有 embedding，语义召回不可用。

首次导入必须指向全新 Neo4j 数据卷。离线导入和创建约束后，`verify --neo4j`
逐键检查实体和关系及其关键属性，并在台账同级的 `verification/` 保存报告。
`state --mark-prepared-verified` 持有台账排他锁重新校验，只有通过后才发布到
`GraphState`。后续变化使用 `kgctl sync` 重放差异。

```bash
docker compose stop neo4j
docker compose run --rm --no-deps --entrypoint neo4j-admin neo4j \
  database import full neo4j \
  --nodes=/import/graph-build/neo4j-import/entities.csv \
  --nodes=/import/graph-build/neo4j-import/aliases.csv \
  --relationships=/import/graph-build/neo4j-import/relationships.csv \
  --multiline-fields=true \
  --array-delimiter=';'
docker compose up -d
```

导入完成后创建约束、索引并发布经核验的图状态。启用语义查询时，`schema` 还会按配置的维度和名称创建 `entity_embeddings` 向量索引。

```bash
docker compose exec -T api kgctl schema
docker compose exec -T api kgctl state \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --mark-prepared-verified
docker compose exec -T api kgctl analyze \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --apply-neo4j
```

混合语义查询使用 OpenAI-compatible embedding 服务。关键 `.env` 设置如下；`LGP_EMBEDDING_DIMENSION` 必须与导入向量和查询服务的输出维度一致。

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

启用语义搜索却没有配置可用的 endpoint/model 时，`/ready` 返回 503，查询继续提供精确、Alias 和全文结果并在 `warnings` 中报告语义通道降级。单个查询向量请求或向量索引查询失败也按同样方式退化为非向量召回。

更完整的试点、全量迁移、验收和不中断源系统约束见 [迁移手册](docs/migration_runbook.md)。

## CLI

| 命令 | 用途 |
|---|---|
| `kgctl snapshot` | 创建不可变、带 SHA-256 的分片快照 |
| `kgctl snapshot --vector-store` | 同时复制并记录 LightRAG 实体向量库 |
| `kgctl verify --manifest` | 重新校验快照 |
| `kgctl build` | 生成 Parquet、实体向量 Parquet、台账、冲突 CSV 和 Neo4j CSV |
| `kgctl verify --neo4j` | 对照台账核验 Neo4j 节点和边 |
| `kgctl sync` | 重放待处理 FULL_SNAPSHOT 差异 |
| `kgctl state` | 计数匹配后发布 `GraphState` |
| `kgctl analyze` | 计算 WCC、K-core、Leiden 和聚合图 |
| `kgctl hierarchy freeze` / `build` | 冻结已发布的单分片输入，生成并核验离线层级和证据样本。见 [06 实验复现](docs/pilot-06/hierarchy.md) |
| `kgctl hierarchy build-published` | 为已发布的整图构建供层级浏览使用的离线结构包 |
| `kgctl alias` | 直接写 ledger 并同步 Neo4j 别名；不使用 HTTP 管理 token |
| `kgctl generate-eval` | 生成确定性搜索评测集 |
| `kgctl evaluate` | 调用 API 并计算搜索指标 |
| `kgctl evaluate-rag` | 在冻结单分片输入上运行 R0–R3 离线检索评测。见 [R0–R3 契约](docs/experiments/r0_r3/README.md) |
| `kgctl community-reports validate` | 校验版本绑定、层级目标、Chunk 原文和实体/关系证据。见 [社区报告](docs/community_reports.md) |
| `kgctl scale validate` | 校验 00–07、合成 `shard-08` 重放和回滚报告。见 [规模校验](docs/scale_validation.md) |
| `kgctl release-gate` | 校验组件版本、配置哈希、证据新鲜度和目标绑定，并能直接重跑规模报告或消费校验结果 |
| `kgctl inspect-vectors` | 检查现有 LightRAG 向量存储 |
| `kgctl serve` | 启动 FastAPI 和静态前端 |

## API 边界

| 端点 | 预算 |
|---|---|
| `/api/entities/search` | 查询最长 300 字符，结果最多 100 |
| `/api/entities/{id}/neighbors` | 每页最多 100，稳定游标 |
| `/api/graph/path` | 最多 3 跳 |
| `/api/graph/components/{id}` | 最多 1,000 节点、2,500 边 |
| `/api/graph/core` | 最多 1,000 节点、2,500 边 |
| `/api/graph/communities/{id}` | 前端默认请求 50 节点、100 边；接口最多 1,000 节点、2,500 边，并绑定 `analysis_version` |
| `/api/graph/isolated` | 每页最多 100，可按名称或 ID 搜索 |
| `/api/graph/components/cursor` | 稳定游标，可过滤节点数范围和分片 |
| `/api/quality/entities` | Degree 0/1 审计；可按证据、冲突、审核和分片过滤 |
| `/api/hierarchy` / `/api/hierarchy/{node_id}/children` | 只读层级，分页最多 100 项，游标绑定层级版本和父节点 |
| `/api/community-reports/{target_id}` | 只读、版本绑定；区分 grounded、abstained、missing 和 stale |
| `/api/entities/search?profile=true` | 服务端分阶段耗时，默认关闭 |
| `/api/query-subgraph` | 最多 50 节点、100 边、2 跳，图版本前后一致 |

所有图查询都通过固定参数化 Cypher 执行，并受 `LGP_QUERY_TIMEOUT_SECONDS` 控制。浏览器不能提交任意查询文本。

层级 API 从已验收的离线产物读取。Compose 默认在 `/app/var/hierarchy/current` 查找，也可用 `LGP_HIERARCHY_BUNDLE` 指向指定版本目录。层级产物须与当前已发布的事实图版本及精确快照集合一致。服务启动后在后台预加载并校验 bundle，完成前 `/ready` 和层级 API 返回带 `Retry-After` 的 503；前端会自动重试。

全量图的浏览结构包通过 `kgctl hierarchy build-published --graph-version <已发布图版本> --output <新目录>` 生成。命令使用当前发布的分片集合构建层级，并在安装前校验实体覆盖与层级关系。完成后将 `LGP_HIERARCHY_BUNDLE` 指向该目录。证据样本与社区报告有各自的构建流程。

社区报告需要同时配置 `LGP_COMMUNITY_REPORTS_PATH`、`LGP_COMMUNITY_REPORTS_FROZEN_DIR` 和 `LGP_COMMUNITY_REPORTS_HIERARCHY_DIR`。报告 bundle 未配置或版本不一致时，V2 显示明确的不可用、missing 或 stale 状态。

`/live` 和兼容端点 `/health` 是进程 liveness，进程接受请求时返回 200；`/ready` 只有在 schema、已发布图和同步门禁均正常时才返回 200，否则返回 503。`/metrics` 输出 Prometheus 文本指标和当前 graph/analysis 版本。`/api/health` 保留详细兼容健康信息。

可选的 `LGP_READ_TOKEN` 保护 GET `/metrics` 和 GET `/api/*`。可通过 `Authorization: Bearer <token>` 或 `X-Read-Token: <token>` 提供。`LGP_ADMIN_TOKEN` 保护 `POST /api/aliases` 和 `POST /api/quality/entities/{identifier}/review`；通过 `Authorization: Bearer <token>` 或 `X-Admin-Token: <token>` 提供。未配置 admin token 时写接口返回 503。`kgctl alias` 在容器内直接写 ledger/Neo4j，不是 HTTP 管理接口。

审计与审核接口包括 `GET /api/quality/summary`、`GET /api/quality/entities`、`POST /api/quality/entities/{identifier}/review` 和 `GET /api/aliases/search`。审核状态为 `unreviewed`、`needs_review`、`approved` 或 `quarantined`；quarantine 是可逆元数据，不物理删除节点或边。

HTTP 请求默认受 20 秒总截止时间和每客户端每分钟 240 次限流保护。`/live`、`/health`
和 `/ready` 不占限流预算；`/api/health` 仍按普通 API 请求处理。超限返回 429，超时返回
504。

Alias 审核 CSV 的导出、重放和投影对账使用部署脚本，而不是 `kgctl` 子命令。`POST /api/aliases` 投影 approved Alias 失败时会写入 fail-closed 标记，使 `/ready` 失败并暂停 Alias 召回。`kgctl alias` 直接写 ledger/Neo4j，失败时返回非零并尽力把投影降回 candidate，但不建立 HTTP 专用的投影 barrier。

```bash
docker compose run --rm --no-deps --entrypoint python api \
  /app/scripts/deployment/alias_recovery.py reconcile \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical
```

## 运维文档

- [系统架构](docs/architecture.md)
- [数据契约](docs/data_contract.md)
- [迁移手册](docs/migration_runbook.md)
- [恢复手册](docs/recovery_runbook.md)
- [R0–R3 离线评测](docs/experiments/r0_r3/README.md)
- [社区报告契约](docs/community_reports.md)
- [规模重放与发布证据](docs/scale_validation.md)
- [V2/V3 知识浏览器](docs/explorer.md)

## 当前限制

- 当前同步模式为 `FULL_SNAPSHOT`，没有实现 `DELTA_EVENTS`。
- DuckDB 台账为单写者设计，并发写者场景需要迁移到 PostgreSQL。
- 首次全量同步采用短暂发布窗口，尚未建设 Shadow Neo4j 集群切换。
- WCC、K-core 和 Leiden 由 `igraph` 离线计算，不依赖 Neo4j GDS。
- `E. coli` 和 `Escherichia coli` 保留为独立原始实体，Alias 不触发物理合并。
- Degree 0 和 Degree 1 实体保留在图中，可通过精确搜索、详情和默认质量审计访问；分片移除只会删除没有其他当前分片支持的实体。
- 实体审计/review/quarantine 当前存放在 Neo4j，尚未通过事实层 CSV 导出；从 Manifest 重建时需使用 Neo4j 备份或重新审核来恢复这些人工状态。
- LLM 实体质量筛选、600 条金标准和 F0–F4 消融按当前范围暂缓，未进入事实图或检索排序。
- 仓库尚未执行真实 R0–R3 指标、真实 06 报告 bundle、00–07 全量导入、合成 `shard-08` 重放或回滚演练。实现和测试不能替代这些实验证据；规模校验输出会单独标记 synthetic 报告。
