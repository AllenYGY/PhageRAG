# 系统架构

## 定位

LightRAG 继续作为知识生产系统。平台从 GraphML 和 KV 来源存储生成独立的全局查询副本。Neo4j 可以随时从快照与 provenance ledger 重建，最终事实依据不在 Neo4j 属性中。

```mermaid
flowchart LR
  A[LightRAG 8 个 NetworkX 分片] --> B[不可变快照 Manifest]
  A --> V[不可变实体向量快照]
  B --> C[流式 GraphML 与来源索引]
  V --> P[实体向量 Parquet]
  C --> D[(Parquet 原始出现记录)]
  C --> E[(DuckDB provenance ledger)]
  P --> E
  E --> F[Neo4j CSV 或幂等批次]
  F --> G[(Neo4j Community)]
  E --> H[WCC / K-core / Leiden]
  H --> I[版本化聚合图与布局]
  G --> J[FastAPI 固定查询]
  D --> J
  I --> J
  J --> K[React + Sigma.js]
```

## 组件职责

| 组件 | 职责 | 可重建 |
|---|---|---|
| 源 LightRAG 分片 | 知识抽取、RAG、GraphML 和 KV 证据 | 否，保持不变 |
| 快照与 Parquet | 保存分片完整出现记录、属性冲突、证据和可选实体向量；向量文件在 Manifest 中带路径、SHA-256、维度、模型和可选记录数 | 否，作为事实层 |
| DuckDB ledger | 当前快照指针、Diff、变更批次、Alias 审核和发布版本 | 否，作为事实层 |
| Neo4j | 在线节点、关系、度数、结构字段、全文索引和可选余弦向量索引 | 是 |
| igraph 分析产物 | WCC、K-core、Leiden、代表实体和固定坐标 | 是 |
| 社区报告投影 | 版本绑定、原文引用的社区标题和 claim；不修改事实层 | 是 |
| 检索与规模证据 | R0–R3 指标、分片校验、重放、回滚和发布门禁 | 否，作为验收证据 |
| FastAPI | 参数化读取、混合召回、预算、超时、限流、健康检查、指标和静态前端 | 是 |

## 数据不变量

1. 原始 ID 只做精确合并，不做大小写折叠、空白折叠或语义合并。
2. 全局实体主键是 `dataset_id + source_id` 的确定性散列，`source_id` 保留原始字符串。
3. 无向关系先对全局端点键排序，再生成确定性 `edge_key`。跨分片相同关系只建一条 Neo4j 边。
4. 同一条边的所有分片出现记录保留在 `edge_occurrences`，Neo4j 只保存 `occurrence_count`、来源摘要和证据计数。
5. 同 ID 的名称、类型或描述冲突保留在冲突 CSV，不用后写覆盖前写。
6. Degree 由合并后的唯一关系重新计算，不继承单分片 Degree。
7. Degree 0 和 Degree 1 节点始终保留，并可通过精确搜索、实体详情和默认质量审计访问。某个分片撤出节点时，只有其他当前分片也不再支持该实体时才删除全局节点。
8. Alias 与原始实体分离。`aliases.csv` 和 `HAS_ALIAS` 关系可从已审核 ledger 状态重建；只有 `approved` 关系参与搜索召回。
9. 每个实体最多导出一个当前向量。存在多个分片向量时，ledger 按 `shard_id, record_id, entity_name` 确定性选择一条；没有匹配向量的实体保留空 embedding。
10. 在线搜索把精确 ID/名称、Alias、全文和向量候选按加权 RRF 融合，不混合不同 provider 的原始相似度分数，也不依赖 LLM reranker。
11. 审计/review/quarantine 是 Neo4j 上的可逆元数据。隔离不会删除节点、边或证据。

## 版本

| 版本 | 存放 | 含义 |
|---|---|---|
| `snapshot_id` | Manifest、ledger | 某个分片不可变输入的版本 |
| `graph_version` | ledger、`GraphState` | 当前已核验的全局图版本 |
| `analysis_version` | 分析目录、`GraphState` | WCC、K-core、Leiden 与布局版本 |
| `vector_model` / `vector_model_version` | Manifest、`entity-vectors.parquet` | 向量来源模型元数据，不替代图或分析版本 |
| `hierarchy_version` | 层级 Manifest | 结构社区和层级快照 |
| `summary_version` | 社区报告 bundle | 证据约束语义摘要版本 |
| `retriever_version` | 发布 Manifest | 在线召回和融合配置版本 |

网页同时显示 `graph_version` 和分析版本。图数据更新后，旧的社区布局继续可见，直到新版离线分析完成。

## 首次发布

```mermaid
sequenceDiagram
  participant ETL as kgctl build
  participant OP as schema/state operator
  participant DB as DuckDB
  participant N as Neo4j
  participant API as FastAPI
  ETL->>DB: 登记 prepared 图版本并导出当前图
  OP->>N: 对全新数据卷离线导入 entities、aliases 和 relationships
  OP->>N: 创建约束、全文索引和可选向量索引
  OP->>N: 对照 ledger 核验节点和边
  OP->>DB: 将核验通过的批次和版本标为 verified
  OP->>N: 写入 GraphState
  API->>N: 读取已发布版本
```

## 增量发布

1. 新完整快照先注册到 ledger，所有分片快照在同一事务中激活以形成下一个期望状态，同时登记一个 `prepared` 图版本。
2. `diff_snapshots` 生成确定性 `ChangeSet` 和可重放假批次。
3. `sync` 先删除受影响边，再按最新全局期望状态重建实体和边。
4. 每个批次成功后才标记 `applied`。断开后可重放 `prepared` 或 `failed` 批次。
5. 只有 Neo4j 节点数和关系数均匹配后才写入 `GraphState.graph_version` 并将批次标为 `verified`。
6. 实体同步同时写入该实体的确定性 embedding，Neo4j 向量索引随节点属性更新。向量库被替换时，受影响实体必须重新同步。

这里没有跨 DuckDB 与 Neo4j 的原子事务。恢复依据是可重放批次、幂等 `MERGE` 和发布前计数核验。

`prepared` 版本在离线首次导入或增量 `sync` 完成前不能被另一个版本覆盖。同一快照的重复 `build` 是幂等的，不会生成空的变更批次。分析只读取已发布快照，因此首次离线导入和增量同步都必须先完成图计数核验与版本发布。

同步期间 `GraphState.sync_in_progress=true`。读路径的 `_ensure_readable()` 会拒绝在线图读取，`/ready` 返回 503；同步失败时不会自动清除该门禁，必须在 ledger/Neo4j 一致后显式重试并发布状态。

## 查询边界

- 所有 Neo4j 查询通过 `Query(timeout=...)` 设置服务端超时。
- `/api/entities/search` 先执行精确归一化 ID/名称和 approved Alias，再按需执行全文与向量召回，最后做加权 RRF。语义参数默认关闭。
- 邻居使用 `limit + 1` 探测下一页，并使用复合排名键与实体 ID 生成稳定游标。
- Component、Core 和 Community 子图都限制节点数、边数和返回属性。
- 路径最多 3 跳，没有无界 variable-length pattern。
- 前端只请求固定端点，不发送 Cypher。
- `/api/entities/search?profile=true` 按请求返回分阶段服务端耗时，默认关闭。
- `/api/community-reports/{target_id}` 只返回通过冻结、层级和原文证据校验的报告；stale 报告仅只读展示。
- `/api/query-subgraph` 只从相关种子出发，最多 50 节点、100 边、2 跳，并拒绝混合图版本。
- `/live` 与 `/health` 只证明 API 进程可响应；`/ready` 检查已发布图、同步门禁、schema warning/错误、Alias 投影 barrier 和语义配置。`/metrics` 输出 Prometheus 文本和版本/计数 gauge。
- `LGP_READ_TOKEN` 可保护 GET `/metrics` 与 `/api/*`，`LGP_ADMIN_TOKEN` 保护 Alias 和实体审核写接口。请求还受固定窗口限流和总截止时间控制。
- Neo4j 与 API 的宿主机端口都只绑定 `127.0.0.1`，研究用户通过 SSH 隧道访问。

## 分析选择

首选实现使用离线 `igraph` 计算 WCC、K-core 和 Leiden。这样可以避免 GDS Community 授权、投影内存和版本兼容问题。分析产物写入版本化目录并可单独重算。

## 已知限制

- 首期只支持 `FULL_SNAPSHOT`，不识别没有显式删除语义的 `DELTA_EVENTS`。
- DuckDB 是单写者台账，在线 API 只读。
- 首次全量导入需要短暂停止平台写入，尚未实现双实例 Shadow cutover。
- 语义/混合召回默认关闭，只有向量维度、模型和归一化一致性验证后才能启用。启用但 embedding 服务未配置时，`/ready` 失败；单次向量召回错误会保留精确、Alias 和全文结果，并在搜索响应中返回 warning。
- 实体 review/quarantine 当前只保存在 Neo4j，尚未进入事实层 CSV。仅靠 Manifest 重建会丢失人工审核元数据。
- LLM 实体质量筛选暂缓，当前事实图、Alias 和检索排序不包含 LLM 质量判定。
- 真实 R0–R3、真实社区报告、00–07 全量、合成 `shard-08` 和回滚演练尚未执行；代码和测试不能替代这些实验证据。
