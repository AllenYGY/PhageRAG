# 恢复手册

## 恢复边界

1. 保护源 LightRAG 分片，停止对源文件的人工修改。
2. 保护 Manifest、Parquet、不可变向量快照、DuckDB ledger、冲突报告和 Alias 审核记录。
3. 从事实层重建 Neo4j 查询副本和索引。
4. 发布计数核验通过的 `GraphState`。
5. 导入 approved Alias，重放完整审核 CSV，并重算或恢复版本化分析。

Neo4j 是派生副本。恢复时不要从 Neo4j 反向覆盖源 GraphML、Parquet 或 ledger，也不要
删除 `/home/zczhao/LightRAG-main` 下的任何文件。容器里的 `/source` 始终是只读挂载。

平台运行数据统一保存在 named volume。不要把恢复结果写回旧 `./var` 绑定目录，也不要
在未备份的情况下删除生产卷。

## 存储与卷名

默认卷名为。

```text
lightrag-graph-platform_graph_var
lightrag-graph-platform_neo4j_data
lightrag-graph-platform_neo4j_logs
```

`LGP_GRAPH_VAR_VOLUME`、`LGP_NEO4J_DATA_VOLUME` 和
`LGP_NEO4J_LOGS_VOLUME` 可用于测试卷切换。生产 `.env` 中的随机密码和管理 token
保持不变，也不要把它们复制到演练日志。

## 备份顺序

先停止写入服务，再导出 ledger 中的 Alias 审核记录。DuckDB 是单 writer，运行中的
API 与导出进程可能互相锁库。

```bash
docker compose stop api
docker compose run --rm --no-deps --entrypoint python api \
  /app/scripts/deployment/alias_recovery.py export \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --output /app/var/backups/aliases.csv
```

Alias 导出完成后停止 Neo4j，再备份卷和数据库，避免快照跨越正在提交的事务。

```bash
docker compose stop neo4j
```

导出 CSV 包含以下字段，并保留 `candidate`、`approved` 和 `rejected` 状态。

```text
dataset_id,entity_key,alias,source,relationship,confidence,review_status
```

备份 `graph_var` 到宿主机。API 镜像已经包含 `/app/scripts` 和常用归档工具，避免依赖
一个未缓存的工具镜像。

```bash
mkdir -p backups
graph_var_volume="$(docker compose config --format json | python3 -c \
  'import json, sys; print(json.load(sys.stdin)["volumes"]["graph_var"]["name"])')"
docker run --rm --user 0:0 \
  -v "${graph_var_volume}:/source:ro" \
  -v "$PWD/backups:/backup" \
  --entrypoint tar lightrag-graph-platform:local \
  -C /source -czf "/backup/graph-var-$(date -u +%Y%m%dT%H%M%SZ).tar.gz" .
```

备份 Neo4j 数据库。镜像名从 Compose 展开结果读取，以同时支持默认 digest 和已验证
的 `LGP_NEO4J_IMAGE` 离线覆盖。

```bash
mkdir -p backups/neo4j
neo4j_image="$(docker compose config --format json | python3 -c \
  'import json, sys; print(json.load(sys.stdin)["services"]["neo4j"]["image"])')"
neo4j_data_volume="$(docker compose config --format json | python3 -c \
  'import json, sys; print(json.load(sys.stdin)["volumes"]["neo4j_data"]["name"])')"
docker run --rm --user 0:0 \
  --entrypoint neo4j-admin \
  -v "${neo4j_data_volume}:/data" \
  -v "$PWD/backups/neo4j:/backup" \
  "$neo4j_image" \
  database dump neo4j --to-path=/backup
```

恢复前核对 tar 文件、Alias CSV 行数、向量快照数量/维度、Neo4j dump 时间和 ledger 的
`graph_version` / `analysis_version`。备份不完整时不要进入导入阶段。实体
review/quarantine 元数据当前只存在 Neo4j，不在 `graph_var` 的 CSV/ledger 导出中；需要
恢复这些人工状态时应保留并验证 Neo4j dump。

完成离线备份后可重新启动 API。

```bash
docker compose up -d
```

## 计数不一致

```bash
docker compose exec -T api kgctl batches \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical
```

`prepared` 或 `failed` 批次可以重试。`sync` 会重新计算全局期望状态并执行幂等
`MERGE`。重试前确认源快照未变化。如果任何持久化字段或端点不一致，不能只靠
“没有新批次”判断完成。

```bash
docker compose exec -T api kgctl sync \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical
```

当日没有待处理批次时，`sync` 仍应执行真实节点和边计数核验。

## 从事实层重建

事实层完整时，优先从 Manifest 重建 CSV，而不是使用未知状态的 Neo4j 副本。先验证
所有源快照，确认历史文件没有丢失或被改写。

```bash
docker compose run --rm --no-deps api \
  verify --manifest /app/var/lake/manifests/lightrag-biomedical/<manifest>.json

docker compose run --rm --no-deps api \
  build /app/var/lake/manifests/lightrag-biomedical/<manifest>.json \
  --output /app/var/rebuild \
  --ledger /app/var/lightrag-ledger.duckdb
```

核对 `/app/var/rebuild/neo4j-import/build-report.json`、冲突 CSV 和
`/app/var/rebuild/neo4j-import`。若 Node 或 Edge 数与预期不一致，不进入 Neo4j
导入。原 Manifest 含向量库时，`build` 还会从 `/app/var/lake` 的不可变副本生成
`/app/var/rebuild/staging/<snapshot>/shard-<id>/entity-vectors.parquet`；检查
`vector_records`、`vector_entities` 和每分片 Parquet，不能只凭节点/边计数推断向量完整。

为重建结果准备新的 Neo4j 卷。不要覆盖当前生产卷，不要删除源 LightRAG 数据。

```bash
export LGP_NEO4J_DATA_VOLUME=lightrag-graph-platform_recovery_neo4j_data
export LGP_NEO4J_LOGS_VOLUME=lightrag-graph-platform_recovery_neo4j_logs
docker compose run --rm var-init
```

Neo4j 中挂载的 `/import` 是完整 `graph_var`，重建 CSV 位于
`/import/rebuild/neo4j-import`。

```bash
docker compose run --rm --no-deps --entrypoint neo4j-admin neo4j \
  database import full neo4j \
  --nodes=/import/rebuild/neo4j-import/entities.csv \
  --nodes=/import/rebuild/neo4j-import/aliases.csv \
  --relationships=/import/rebuild/neo4j-import/relationships.csv \
  --multiline-fields=true \
  --array-delimiter=';'
```

启动后创建索引并核验。

```bash
docker compose up -d neo4j
docker compose up -d api
docker compose ps
docker compose exec -T api kgctl schema
docker compose exec -T api kgctl verify \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --neo4j
docker compose exec -T api kgctl state \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --mark-prepared-verified
```

启用混合语义搜索时，恢复环境必须保留原向量维度、模型和索引名称，并在启动前恢复同一个
embedding 服务配置。`kgctl schema` 才会创建 `entity_embeddings` 余弦向量索引。schema
阻断型 schema warning/error、索引不可用或 embedding 客户端未配置都会使 `/ready`
返回 503；不能以
`/health` 的 200 代替。

## 从 Alias CSV 重建

事实层 rebuild 的 `aliases.csv` 已包含当前实体上的 approved `EntityAlias` 节点，
`relationships.csv` 已包含 approved `HAS_ALIAS` 和 `RELATED_TO`。前面三项一起导入时，
新图上已经恢复 approved Alias 的搜索投影。七列 recovery CSV 仍用于保留
`candidate`、`approved`、`rejected` 的完整审核记录，并用于恢复旧实例中未被本次
Manifest 覆盖的人工审核状态。

完成 Neo4j 导入、schema 初始化和计数核验，并在 API 保持停止时重放完整审核 CSV。

```bash
docker compose stop api
docker compose run --rm --no-deps --entrypoint python api \
  /app/scripts/deployment/alias_recovery.py replay \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --csv /app/var/backups/aliases.csv
```

回放按以下顺序保证审核边界。

1. `approved` Alias 先以 `candidate` 写入 ledger 和 Neo4j。
2. candidate 成功投影后，再投影 approved 并写回 ledger。
3. 最后一步失败时尝试把 Neo4j 降回 candidate，并返回非零状态。
4. candidate 和 rejected 保持不可搜索，但可在实体详情中查看。

脚本失败时保持 API 停止。修复实体缺失或 Neo4j 错误后从同一 CSV 幂等重放。确认
`restored` 等于 CSV 行数、approved 只召回 approved 后，再启动 API。

```bash
docker compose up -d api
curl -fsS "http://127.0.0.1:9680/api/entities/search?q=<approved-alias>"
curl -fsS "http://127.0.0.1:9680/api/entities/search?q=<candidate-alias>"
```

第二条查询只能通过普通实体匹配返回结果，不能以 Alias match reason 命中。任一状态
不符合预期时，重新关闭 API 并执行 CSV 回放诊断。

如果存在 `lightrag-ledger.duckdb.alias-projection.json` marker，API 必须保持
`/ready` 503，搜索必须关闭 Alias 召回。当前 marker 由 HTTP approved Alias 写入建立；
七列 CSV replay 失败则保持 API 停止并返回错误。修复实体缺失或 Neo4j 错误后执行定向
reconcile。

```bash
docker compose run --rm --no-deps --entrypoint python api \
  /app/scripts/deployment/alias_recovery.py reconcile \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical
```

`reconcile` 不是 `kgctl` 子命令。它读取 marker 中的 entity/alias，在 ledger 中选择最高
优先级审核状态，重放或移除 Neo4j projection，再核对结果并清除 marker。输出
`projection_unblocked=true` 后重新启动 API，确认 `/ready` 为 200。

## 向量恢复

每个 Manifest 的 `vector_stores` 条目记录 `snapshot_path`、SHA-256、大小、维度、可选
记录数、模型和版本。恢复时先比较实际不可变副本与 Manifest；不要从可能已变化的
`/source` 覆盖历史文件。向量文件损坏但原输入仍与记录哈希一致时，可把原文件复制回
Manifest 指定的 `lake/.../vector-stores/...` 路径，再重新执行 `verify --manifest`。
哈希不一致表示源文件已变化，应创建新快照和新图版本。

只恢复图 CSV 而没有向量副本时，Node/Edge 计数仍可能正确，但 `entity-vectors.parquet`
不会生成，实体 `embedding:double[]` 为空。语义启用后 `/ready` 只能证明 schema 和查询
embedding 配置可用，不能证明实体向量覆盖完整；必须额外核对 build report 和 Parquet。

## 健康、指标与审计验收

- `/live` 和 `/health` 始终表示 API 进程 liveness，返回 200 不代表图可读。
- `/ready` 是发布门禁：未发布图、sync-in-progress、阻断型 schema warning/error、向量配置缺失
  或 Alias projection barrier 都必须返回 503。
- `/metrics` 暴露 Prometheus 文本、graph/analysis 版本、节点、边、Degree 0/1 和未解析
  证据计数。
- 设置 `LGP_READ_TOKEN` 时，GET `/api/*` 和 `/metrics` 要使用 Bearer 或
  `X-Read-Token`。设置 `LGP_ADMIN_TOKEN` 时，Alias 写和实体审核写使用 Bearer 或
  `X-Admin-Token`。

```bash
curl -fsS http://127.0.0.1:9680/live
curl -fsS http://127.0.0.1:9680/ready
curl -fsS http://127.0.0.1:9680/metrics
curl -fsS \
  "http://127.0.0.1:9680/api/quality/entities?degrees=0&degrees=1&limit=50"
```

若 `LGP_READ_TOKEN` 非空，为后两个 API/metrics 命令增加
`-H "Authorization: Bearer <read-token>"`。检查 `GET /api/quality/entities` 能分别筛出
Degree 0/1、evidence/conflict/review/quarantine 和 shard，并确认审核状态可以
`needs_review -> quarantined -> 解除隔离` 逆转。隔离操作不得改变节点、边或 Degree。

实体审核状态当前只保存在 Neo4j，事实层 CSV 不备份这些字段。若重建时没有恢复已验证的
Neo4j dump，发布前必须把人工 review/quarantine 状态视为丢失并重新审核。

## 从 Neo4j 备份恢复

只有 ledger 或 CSV 事实层不可用时，才把 Neo4j dump 作为派生副本恢复。先恢复
`graph_var` 和 ledger，再在同一版本下恢复 Neo4j。

为恢复建立独立卷，不要原地覆盖生产卷。

```bash
docker volume create lightrag-graph-platform_restore_var
docker volume create lightrag-graph-platform_restore_neo4j_data
docker volume create lightrag-graph-platform_restore_neo4j_logs
```

将已验证的 `graph_var` 归档解压到新卷。

```bash
docker run --rm --user 0:0 \
  -v "$PWD/backups:/backup:ro" \
  -v lightrag-graph-platform_restore_var:/app/var \
  --entrypoint tar lightrag-graph-platform:local \
  -xzf /backup/<graph-var-archive>.tar.gz -C /app/var

export LGP_GRAPH_VAR_VOLUME=lightrag-graph-platform_restore_var
export LGP_NEO4J_DATA_VOLUME=lightrag-graph-platform_restore_neo4j_data
export LGP_NEO4J_LOGS_VOLUME=lightrag-graph-platform_restore_neo4j_logs
docker compose run --rm var-init
```

Neo4j dump 的恢复命令必须使用与 dump 相同版本的镜像。执行以下命令。

```bash
neo4j_image="$(docker compose config --format json | python3 -c \
  'import json, sys; print(json.load(sys.stdin)["services"]["neo4j"]["image"])')"
docker run --rm --user 0:0 \
  --entrypoint neo4j-admin \
  -v lightrag-graph-platform_restore_neo4j_data:/data \
  -v "$PWD/backups/neo4j:/backup:ro" \
  "$neo4j_image" \
  database load neo4j --from-path=/backup

docker compose up -d neo4j
docker compose up -d api
docker compose exec -T api kgctl schema
docker compose exec -T api kgctl verify \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --neo4j
docker compose exec -T api kgctl state \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical \
  --mark-prepared-verified
```

恢复完成后按上一节从 Alias CSV 回放。

## 隔离恢复演练

演练必须使用独立项目名、独立 `graph_var`、独立 Neo4j 卷和独立端口，不停止也不覆盖
生产。下面使用备份归档和新卷。

```bash
docker volume create lightrag-graph-platform_drill_var
docker volume create lightrag-graph-platform_drill_neo4j_data
docker volume create lightrag-graph-platform_drill_neo4j_logs

docker run --rm --user 0:0 \
  -v "$PWD/backups:/backup:ro" \
  -v lightrag-graph-platform_drill_var:/app/var \
  --entrypoint tar lightrag-graph-platform:local \
  -xzf /backup/<graph-var-archive>.tar.gz -C /app/var

export LGP_GRAPH_VAR_VOLUME=lightrag-graph-platform_drill_var
export LGP_NEO4J_DATA_VOLUME=lightrag-graph-platform_drill_neo4j_data
export LGP_NEO4J_LOGS_VOLUME=lightrag-graph-platform_drill_neo4j_logs
export LGP_API_PORT=19680
export LGP_NEO4J_HTTP_PORT=17474
export LGP_NEO4J_BOLT_PORT=17687
docker compose -p lightrag-graph-drill run --rm var-init
```

在演练卷中重建或导入 Neo4j，然后依次完成。

1. `kgctl schema` 成功，唯一约束、全文索引和启用语义时的
   `entity_embeddings` 向量索引可用。
2. `kgctl verify --neo4j` 的节点、边、孤立节点和 degree-one 计数匹配。
3. `kgctl state --mark-prepared-verified` 发布 ledger 中记录的版本。
4. Alias CSV 的 `restored` 数等于源行数，approved/candidate 状态一致。
5. `aliases.csv` 和 approved `HAS_ALIAS` 已由首次导入恢复；replay 后 candidate/rejected
   仍不可搜索。若存在 projection marker，`alias_recovery.py reconcile` 成功。
6. 向量启用时，Manifest、build report、实体 embedding 和向量索引状态一致。
7. Degree 0/1 实体可通过精确搜索、邻居/证据和质量审计访问。
8. Community、Component、Core 和 cursor component 子图均不超过预算。
9. `/live`、`/health` 返回 200，`/ready` 只在门禁通过时返回 200，`/metrics` 暴露
   Prometheus 指标。
10. 审核/quarantine 状态已从受保护的 Neo4j dump 恢复，或已明确标记为待重新审核。
11. 演练 API 和前端只通过 `127.0.0.1:19680` SSH 隧道访问。

演练成功后再决定是否回切。失败时保留演练卷和命令日志用于诊断，不影响生产。

## 同步中断

中断后的 sync job 与批次状态必须从 ledger 查询。先确认源快照未变化，再重试。

```bash
docker compose exec -T api kgctl batches \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical
docker compose exec -T api kgctl sync \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical
```

若 `GraphState.sync_in_progress` 仍为 true，保持 `/ready` 返回 503，并阻止前端流量
进入。

## Neo4j 约束问题

Neo4j Community 5.26 可能不支持关系唯一约束。初始化 schema 时平台会记录类似以下
warning。

```text
relationship uniqueness constraint unavailable
```

该 warning 不阻止离线导入和计数核验继续。关系唯一性仍由确定性 `edge_key`、`MERGE`、
端点冲突检测和批次核验负责。平台把这一已知的 Community 约束能力提示视为 advisory，
不会单独阻断 `/ready`；其他 warning 或 schema error 仍会使 readiness 失败。当前
Neo4j 5.26.32 试点已成功建立该约束且 `kgctl schema` 返回空 warning。

## 故障分类

| 症状 | 优先检查 |
|---|---|
| API `degraded` | Neo4j 健康、`GraphState`、`sync_in_progress` |
| `/ready` 返回 503 | schema、图发布状态、同步任务或分析版本 |
| Neo4j 查询超时 | 连接、Page Cache、索引状态、Hub 邻居查询 |
| 计数不一致 | 最后一个 verified 批次、缺失端点、CSV 导入日志 |
| 搜索找不到刚同步实体 | 批次是否 verified、全文索引是否在线 |
| 语义搜索无结果或 warning | 向量快照、Manifest 维度/模型、实体 embedding、向量索引和查询 endpoint |
| 邻居翻页重复 | 请求参数里的排序模式和游标是否一致 |
| 孤立节点搜索失败 | 是否错误设置了 Degree 过滤 |
| 证据无法打开 | ledger 是否与当前快照和文档状态一致 |
| Alias 命中异常 | `aliases.csv`/approved `HAS_ALIAS` 导入、七列 CSV 回放、projection marker 和 ledger 审核状态 |

## 发布前检查表

- Manifest 与所有快照文件 SHA-256 匹配。
- 向量启用时，Manifest 向量副本、`entity-vectors.parquet`、维度/模型和导入计数一致。
- `build-report.json` 的节点和边计数符合当前数据版本。
- 冲突 CSV 已审阅。
- `kgctl verify --neo4j` 的节点、边、孤立节点和 degree-one 计数匹配。
- `GraphState.sync_in_progress` 为 false。
- `/live`、`/health`、`/ready` 的语义符合各自职责，`/metrics` 可读取且版本/计数正确。
- Degree 0/1 实体精确搜索和质量审计可用。
- `aliases.csv`、approved `HAS_ALIAS`、七列 Alias recovery CSV 和 projection marker 均已验证，approved 只召回 approved。
- 实体 review/quarantine 已通过 Neo4j dump 恢复，或明确记录为待重新审核。
- 2-core、Component 和 Community 子图都遵守预算。
- 证据查询返回原文和 `(shard_id, chunk_id)` 来源。
- `graph_var` 卷、上一版 Neo4j CSV、ledger 和 analysis 目录仍可访问。
- 恢复演练实际完成到导入、索引、计数、Alias 回放和 API 查询。
