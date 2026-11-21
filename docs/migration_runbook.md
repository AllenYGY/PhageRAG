# 迁移手册

## 安全边界

本手册把现有 LightRAG 分片迁移到一个独立的 Neo4j 查询副本。全过程不修改
`/home/zczhao/LightRAG-main`，不重建 LLM 抽取结果，也不切换原 RAG 服务。

源目录以只读方式挂载到容器的 `/source`。恢复、重建和演练过程中，不要删除、
移动或覆盖源 GraphML、KV 或向量库。Neo4j、Parquet、DuckDB ledger 和分析目录都是
可重建的派生数据，但恢复时必须先备份。

## 存储布局

容器统一使用 Compose named volume，不在宿主机创建权限不确定的 `./var` 运行目录。

```text
/home/zczhao/lightrag-graph-platform
  源码、Compose 和 .env
  backups/                         恢复到宿主机的备份文件

lightrag-graph-platform_graph_var   named volume, 挂载为 /app/var
  lake/                            不可变快照与 staging
  lightrag-ledger.duckdb
  graph-build/neo4j-import/         Neo4j CSV
  analytics/                       版本化分析结果
  rebuild/                         派生图重建输出
  recovery-import/                 恢复导入材料
  backups/                         卷内临时备份
  evaluation/                      评测输出

lightrag-graph-platform_neo4j_data  Neo4j 派生数据库
lightrag-graph-platform_neo4j_logs  Neo4j 日志
```

`api`、`exec api`、`docker compose run --rm --no-deps api ...` 以及 Neo4j 的
`/import` 都指向同一个 `graph_var`。因此 build 生成的 CSV 不需要再次复制到宿主机，
`exec api` 也能读取 `run` 命令创建的 ledger、分析目录和评测文件。

卷名可通过 `LGP_GRAPH_VAR_VOLUME`、`LGP_NEO4J_DATA_VOLUME` 和
`LGP_NEO4J_LOGS_VOLUME` 覆盖。生产部署应保持默认名称稳定，隔离导入或恢复演练应
使用新名称。

## 上线前检查

```bash
ssh zczhao
hostname
df -h /home
free -h
docker version
docker compose version
```

至少保留以下空间。

- 一次分片快照和 Parquet 写放大空间。
- Neo4j 数据卷、日志和索引空间。
- 重建旧版本所需的第二套临时数据卷空间。
- `graph_var` 卷、Neo4j dump 和宿主备份文件的完整副本空间。

开始前记录源文件的大小、修改时间和 SHA-256。平台的快照命令会自动完成 SHA-256，
但不要在平台之外改写源文件。

## 环境准备

新主机按示例创建环境文件。

```bash
cd /home/zczhao/lightrag-graph-platform
cp .env.example .env
chmod 600 .env
```

在 `.env` 中设置长随机 Neo4j 密码和另一个长随机管理 token。

```dotenv
LGP_NEO4J_PASSWORD=<secret>
LGP_ADMIN_TOKEN=<secret>
LGP_READ_TOKEN=
LGP_SOURCE_ROOT=/home/zczhao/LightRAG-main/shards
LGP_DATASET_ID=lightrag-biomedical
```

已有远端部署保留原 `.env` 中的随机密码和 token，不重新生成、不打印、不提交。
只读检查至少应确认文件权限、Neo4j 密码和管理 token 都存在。`LGP_READ_TOKEN` 为空时
GET API 只依赖 loopback 边界；需要额外访问控制时应设置另一个长随机 token。

```bash
stat -c '%a' .env
grep -Eq '^LGP_NEO4J_PASSWORD=.+$' .env
grep -Eq '^LGP_ADMIN_TOKEN=.+$' .env
```

默认 Neo4j 镜像保持 digest 固定。若镜像中心不可达，只能导入已按 OCI manifest、
config 和全部 layer digest 校验的离线归档，再通过现有 `LGP_NEO4J_IMAGE` 覆盖为同一
版本与 digest 对应的本地标签。必须记录所用 tag、索引 digest、子 manifest digest
和每个 layer digest。

构建 API 镜像。

```bash
docker compose build api
```

镜像构建和 Compose 运行使用同一个 `LGP_RUNTIME_UID`/`LGP_RUNTIME_GID`。默认均为
`10001:10001`；如果覆盖，镜像与容器的数值身份必须一起变化。

## 首次初始化与旧 var 迁移

`var-init` 以 root 启动，只负责卷初始化。它会在新卷上创建
`lake`、`analytics`、`graph-build/neo4j-import`、`rebuild`、`recovery-import`、
`backups` 和 `evaluation`，然后递归把所有权修正到运行时 UID/GID。

首次把旧 `./var` 迁入 named volume 前，必须停止所有可能写 ledger 的 API、`run`
容器、build、sync 和分析任务。不要复制仍在写入的 DuckDB 文件。

```bash
docker compose stop api
docker ps \
  --filter label=com.docker.compose.project=lightrag-graph-platform \
  --filter status=running
```

确认没有 `kgctl` 写进程后，先备份旧绑定目录。备份只读取旧目录，不删除或移动源
LightRAG 数据。

```bash
mkdir -p backups
tar -C . -czf "backups/legacy-var-$(date -u +%Y%m%dT%H%M%SZ).tar.gz" var
```

然后初始化新卷。

```bash
docker compose run --rm var-init
docker compose run --rm --no-deps --entrypoint sh api -c \
  'test -w /app/var && test -w /app/var/lake && test -w /app/var/graph-build/neo4j-import'
docker compose run --rm --no-deps --entrypoint sh api -c \
  'stat -c "%u:%g %n" /app/var /app/var/lake /app/var/analytics /app/var/graph-build/neo4j-import'
```

若 `graph_var` 是新卷且 `LGP_LEGACY_VAR_PATH` 指向的旧 `./var` 非空，初始化器只会在
卷为空时复制一次，并写入 `.legacy-var-imported` 标记。旧绑定目录保持不变，用于
回切和验证。

若目标卷已有独立数据，初始化器不会用旧目录覆盖它。需要迁入另一份旧树时，为它设置
一个新的 `LGP_GRAPH_VAR_VOLUME`，然后重新运行 `var-init`。不要先删除源文件或旧卷。

`docker compose up` 会自动等待 `var-init` 成功后再启动 Neo4j 和 API。手工执行
`docker compose run --rm --no-deps api ...` 会跳过依赖服务，因此首次执行前必须已经
运行过 `docker compose run --rm var-init`。

## 分片 06 试点

试点先验证 GraphML 解析、来源索引、可选向量、CSV 导入和查询行为。不要把未实测的
单分片边数直接当作验收值。先只读检查 LightRAG 实体向量库的声明维度、抽样归一化和
全记录数。

```bash
docker compose run --rm --no-deps api \
  inspect-vectors /source/rag_storage_shard_06/vdb_entities.json \
  --scan-count \
  --expected-dimension 1024
```

确认输出中的 `dimension_compatible`、`dimension_mismatches`、`records` 和
`sample_norm_range` 符合上游模型预期后再复用向量。快照会复制原向量文件并校验
SHA-256，不会修改 `/source`。

```bash
docker compose run --rm --no-deps api \
  snapshot \
  --source-root /source \
  --lake /app/var/lake \
  --dataset lightrag-biomedical \
  --shards 06 \
  --vector-store entities-06=/source/rag_storage_shard_06/vdb_entities.json \
  --vector-model text-embedding-v4 \
  --vector-model-version '<verified-version>'
```

`--vector-store` 可重复。名称或源路径必须含独立的两位分片号；平台先看
`source_path`、再看 `name`，并按 `(?:^|[-_/])(\d{2})(?:[-_/.]|$)` 的第一处匹配推断分片，
并把该分片与本次 Manifest 校验。`entities-06` 和 `rag_storage_shard_06` 都可满足推断，
但 `entities6`、`shard 06` 不可。不要只凭文件名无分片号的 `vdb_entities.json` 命名
向量库。

列出生成的 Manifest。

```bash
docker compose run --rm --no-deps --entrypoint sh api -c \
  'find /app/var/lake/manifests/lightrag-biomedical -type f -name "*.json" -printf "%T@ %p\n" | sort -n | tail -1'
```

校验快照并构建 Parquet、台账和 Neo4j CSV。

```bash
docker compose run --rm --no-deps api \
  verify --manifest /app/var/lake/manifests/lightrag-biomedical/<snapshot>.json

docker compose run --rm --no-deps api \
  build /app/var/lake/manifests/lightrag-biomedical/<snapshot>.json \
  --output /app/var/graph-build \
  --ledger /app/var/lightrag-ledger.duckdb
```

从同一卷检查 `graph-build/neo4j-import/build-report.json`、两个冲突 CSV 和
`graph-build/neo4j-import`。记录节点、唯一无向边、Degree 0/1、异常端点、证据状态、
`vector_records`、`vector_entities` 和向量维度。使用向量时还应确认
`graph-build/staging/<snapshot>/shard-06/entity-vectors.parquet` 存在且非空。

`graph-build/neo4j-import` 必须同时含 `entities.csv`、`aliases.csv` 和
`relationships.csv`。`aliases.csv` 是当前实体上的 approved `EntityAlias` 节点，
`relationships.csv` 同时含 approved `HAS_ALIAS` 和 `RELATED_TO` 关系。若试点使用
`kgctl alias` 或 HTTP 管理接口建立了审核记录，重新执行 build 后这些 approved 记录会
重新进入导出文件。

## 试点 Neo4j 导入

首次导入必须使用空的 Neo4j 数据卷。不要覆盖正在使用或尚未验收的库。需要与现有库
隔离时，先为新导入设置新的卷名。

```bash
export LGP_NEO4J_DATA_VOLUME=lightrag-graph-platform_pilot_neo4j_data
export LGP_NEO4J_LOGS_VOLUME=lightrag-graph-platform_pilot_neo4j_logs
docker compose run --rm var-init
```

执行全量 CSV 导入。`graph_var` 在 Neo4j 中挂载为只读 `/import`，CSV 的实际位置是
`/import/graph-build/neo4j-import`。

```bash
docker compose run --rm --no-deps --entrypoint neo4j-admin neo4j \
  database import full neo4j \
  --nodes=/import/graph-build/neo4j-import/entities.csv \
  --nodes=/import/graph-build/neo4j-import/aliases.csv \
  --relationships=/import/graph-build/neo4j-import/relationships.csv \
  --multiline-fields=true \
  --array-delimiter=';'
```

启动 Neo4j 和 API。

```bash
docker compose up -d neo4j
docker compose up -d api
docker compose ps
docker compose exec -T api kgctl schema
```

若启用混合语义搜索，schema 还必须创建 `entity_embeddings` 余弦向量索引。在 `.env`
中设置与快照记录的 1024 维向量一致的配置，然后重建 API 并执行 schema。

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

```bash
docker compose up -d --force-recreate api
docker compose exec -T api kgctl schema
```

`kgctl schema` 输出中的 warning 为空，且 `/ready` 返回 200，才表示 schema、向量索引和
查询 embedding 配置可用。启用语义搜索但 endpoint/model 未配置时，readiness 必须为
503。仅创建索引不会补齐缺失实体向量；没有向量的实体仍只能通过精确、Alias 或全文召回。

核验 ledger 与 Neo4j。

```bash
docker compose exec -T api kgctl verify \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --neo4j
```

`kgctl build` 只登记 `prepared` 版本。新版 `verify --neo4j` 从台账按批读取
每个实体和关系的键及关键属性，用 Neo4j 索引核验，再比对集合基数。向量值与原文回链
单独验收。报告、批次进度和 mismatch 明细写入台账同级的
`verification/<run>/`。首次发布会匹配 Manifest 和 build-report，非默认构建路径
使用 `--build-report` 指定。

全量多分片台账超过约 1 GiB 时，为 API/CLI 容器显式设置
`LGP_DUCKDB_MEMORY_LIMIT`（例如 `16GB`）和 `LGP_DUCKDB_THREADS`（例如 `8`）。
这两个参数只调整 DuckDB 的资源上限，不会跳过批次、采样或改变核验口径。

下面的命令持有台账排他锁，独立重跑整图核验。只有本次报告为 `PASSED` 时才发布。
中断后可重复运行同一命令，重新校验、补齐发布状态并解除读取门禁。

```bash
docker compose exec -T api kgctl state \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --mark-prepared-verified
```

## 试点功能验收

通过 SSH 隧道访问。若设置了 `LGP_API_PORT`，把本地端口同步调整。

```bash
ssh -N -L 9680:127.0.0.1:9680 zczhao
```

本地浏览器打开 `http://127.0.0.1:9680`，并检查以下事项。

1. `/live` 和 `/health` 返回 200；未发布、同步中、阻断型 schema warning/error 或 Alias
   projection barrier 存在时，`/ready` 返回 503。
2. `curl -fsS http://127.0.0.1:9680/metrics` 能看到 `lgp_up`、`lgp_ready`、
   `lgp_graph_info`、图节点/边和 Degree 0/1 gauge。设置 `LGP_READ_TOKEN` 时，API 和
   metrics 请求必须携带 Bearer 或对应 read-token header。
3. 精确搜索原始 ID 和名称能返回试点实体。
4. `approved` Alias 能召回实体，`candidate` Alias 不参与搜索。
5. 启用语义搜索后，改写式查询可以返回 `semantic` match reason；正常查询的
   `warnings` 为空。禁用语义搜索时不得声称执行了向量召回。
6. Hub 邻居首批不超过 30，游标加载没有重复。
7. 关系点击后可以看到 Chunk 原文。
8. `/api/quality/entities` 默认列出 Degree 0/1，可按 evidence、conflict、
   review status 和 shard 过滤；Degree 0 实体仍可通过精确搜索进入详情。
9. 用 admin token 调用 `POST /api/quality/entities/{identifier}/review` 标记
   `needs_review`，再标记 `quarantined` 和解除隔离，确认节点、边和 Degree 不变。
10. `GET /api/aliases/search` 可查看审核状态；Alias 或审核写接口未配置
    `LGP_ADMIN_TOKEN` 时返回 503。
11. Component、Core 和 cursor component 子图不超过 1,000 节点、2,500 边。
12. 超时或边界参数由 API 返回 4xx/504，而不是执行无界查询。

审核接口的最小请求示例如下。两个 GET 在设置 `LGP_READ_TOKEN` 时需要 read token；
POST 使用 `LGP_ADMIN_TOKEN`。

```bash
curl -fsS \
  -H "Authorization: Bearer <read-token>" \
  "http://127.0.0.1:9680/api/quality/entities?degrees=0&limit=50"

curl -fsS -X POST \
  -H "Authorization: Bearer <admin-token>" \
  -H "Content-Type: application/json" \
  -d '{"review_status":"quarantined","note":"pilot audit"}' \
  "http://127.0.0.1:9680/api/quality/entities/<entity-id>/review"

curl -fsS \
  -H "Authorization: Bearer <read-token>" \
  "http://127.0.0.1:9680/api/aliases/search?review_status=approved&limit=50"
```

HTTP `POST /api/aliases` 在 approved Alias 投影期间失败后，会在 ledger 旁保留
`lightrag-ledger.duckdb.alias-projection.json` fail-closed 标记。此时 `/ready` 为 503，
在线搜索自动关闭 Alias 召回。`kgctl alias` 不使用这个 HTTP barrier，失败时返回非零并
尽力把 Neo4j 投影降回 candidate。修复缺失实体或 Neo4j 错误后执行：

```bash
docker compose run --rm --no-deps --entrypoint python api \
  /app/scripts/deployment/alias_recovery.py reconcile \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical
```

`reconcile` 不是 `kgctl` 子命令。它按 marker 中的 entity/alias 比较 ledger 和 Neo4j，
修复投影或移除 stale projection，成功后清除 marker；随后重新确认 `/ready` 为 200。

## 其余 7 个分片

试点的逐键核验、发布、API 与原文回链验收通过后，在新的 Compose 项目中为
`00` 至 `07` 创建同一时点的 Manifest。全量彩排从快照开始使用独立的
`graph_var`、DuckDB、Neo4j 数据卷和日志卷。选择未占用的端口和卷名，并从同一个
Shell 完成后续步骤。如果生产系统持续写入，待输入文件的大小和 mtime 稳定后再快照。

```bash
export COMPOSE_PROJECT_NAME=lightrag-graph-platform-full-v1
export LGP_GRAPH_VAR_VOLUME=lightrag-graph-platform_full_v1_graph_var
export LGP_NEO4J_DATA_VOLUME=lightrag-graph-platform_full_v1_neo4j_data
export LGP_NEO4J_LOGS_VOLUME=lightrag-graph-platform_full_v1_neo4j_logs
export LGP_LEGACY_VAR_PATH="$(mktemp -d)"
export LGP_API_PORT=19680
export LGP_NEO4J_HTTP_PORT=27474
export LGP_NEO4J_BOLT_PORT=27687
export LGP_FULL_BUILD_DIR=/app/var/graph-build/full-v1
docker compose run --rm var-init
```

```bash
docker compose run --rm --no-deps api \
  snapshot \
  --source-root /source \
  --lake /app/var/lake \
  --dataset lightrag-biomedical \
  --shards 00,01,02,03,04,05,06,07 \
  --vector-store entities-00=/source/rag_storage_shard_00/vdb_entities.json \
  --vector-store entities-01=/source/rag_storage_shard_01/vdb_entities.json \
  --vector-store entities-02=/source/rag_storage_shard_02/vdb_entities.json \
  --vector-store entities-03=/source/rag_storage_shard_03/vdb_entities.json \
  --vector-store entities-04=/source/rag_storage_shard_04/vdb_entities.json \
  --vector-store entities-05=/source/rag_storage_shard_05/vdb_entities.json \
  --vector-store entities-06=/source/rag_storage_shard_06/vdb_entities.json \
  --vector-store entities-07=/source/rag_storage_shard_07/vdb_entities.json \
  --vector-model text-embedding-v4 \
  --vector-model-version '<verified-version>'
```

对新 Manifest 执行 `verify` 和 `build --output "$LGP_FULL_BUILD_DIR"`。
`build` 会在新台账中激活 Manifest 的分片快照。把试点导入示例中的 CSV 路径改为
`/import/graph-build/full-v1/neo4j-import`，导入到新的空 Neo4j 卷。保留试点项目、
三套卷与已验证备份直到全量验收及回切演练完成。

## 全量验收

```bash
docker compose exec -T api kgctl verify \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --expect-nodes 1638436 \
  --expect-edges 3103803 \
  --neo4j \
  --build-report "$LGP_FULL_BUILD_DIR/neo4j-import/build-report.json"
```

节点和边基线对应同一批源数据。新快照有变化时用新基线，并在报告中记录差异。
逐键报告通过后发布整图，再生成并应用分析。

```bash
docker compose exec -T api kgctl state \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --build-report "$LGP_FULL_BUILD_DIR/neo4j-import/build-report.json" \
  --mark-prepared-verified

docker compose exec -T api kgctl analyze \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --apply-neo4j
```

验收报告至少记录以下值。

```text
Node records                 2,385,474
Unique nodes                 1,638,436
Edge records                 3,335,756
Unique undirected edges      3,103,803
Duplicate edge records         231,953
Isolated nodes                 308,938
Degree-one nodes               748,980
Connected components           348,137
Largest component            1,233,880
Largest component ratio         75.31%
Highest degree                 10,748
```

向量启用时另记录 `build-report.json` 的 `vector_records`、`vector_entities`、各分片
Parquet 数量、embedding dimension 和模型版本。缺失向量不会改变图计数，所以节点/边核验
通过不能证明语义覆盖完整。

## 后续快照同步

首次离线导入完成后必须执行 `state --mark-prepared-verified`，之后才能运行
`kgctl analyze`。分析严格读取已发布快照，未发布版本不会出现在 API 和前端。

后续只对发生变化的分片创建新 Manifest 和 build。`build` 会登记新的 `prepared`
图版本并生成差异批次，然后执行 `sync`。如果已有尚未导入或同步的 `prepared` 版本，
`build` 会拒绝用另一版本覆盖它。重复构建同一快照不会新增空的变更批次。

```bash
docker compose exec -T api kgctl batches \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical

docker compose exec -T api kgctl sync \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical
```

发布前检查 API 的 `GraphState.sync_in_progress` 为 false。同步期间 `/ready` 必须返回
503，在线图读取返回 busy/unavailable，不能只依赖 `/health` 的 200。同步成功后重新执行
逐键核验和 `kgctl state --mark-prepared-verified`，再确认 `/ready` 返回 200。

## 回切

保留以下内容至少一个发布周期。

- 上一套 Neo4j CSV 和 dump。
- 上一套 named volume 或已测试的恢复副本。
- Manifest、Parquet、ledger、冲突报告和 Alias CSV。
- 当时的 `analysis_version` 目录。

回切只替换可重建 Neo4j 副本和 `graph_var` 的已验证副本。不要删除源 LightRAG
数据，也不要用 Neo4j 反向覆盖 GraphML、Parquet 或 ledger。具体操作见
[恢复手册](recovery_runbook.md)。
