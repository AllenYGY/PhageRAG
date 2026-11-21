# 数据契约

## 快照输入

每个分片必须同时提供以下 6 个文件。

| 角色 | 文件名 |
|---|---|
| GraphML 图 | `graph_chunk_entity_relation.graphml` |
| 实体来源 | `kv_store_entity_chunks.json` |
| 关系来源 | `kv_store_relation_chunks.json` |
| 文本块 | `kv_store_text_chunks.json` |
| 完整文档 | `kv_store_full_docs.json` |
| 文档状态 | `kv_store_doc_status.json` |

快照创建时对每个文件计算 SHA-256。`(dataset_id, shard_id, snapshot_id, role)` 对应不可变副本。重复生成同一快照必须复用已经校验的文件，不得修改历史批次状态。

## 实体向量快照

LightRAG 实体向量库是可选的第 7 类输入。`snapshot --vector-store NAME=PATH` 会读取并验证 NanoVectorDB JSON，把原文件复制到 Manifest 指向的不可变 `vector-stores/` 路径，并记录以下元数据。`PATH` 必须位于 `--source-root` 下；`NAME` 是唯一的可移植文件名组件，只允许字母、数字、点、下划线和连字符。

| 字段 | 含义 |
|---|---|
| `name` | 可移植、唯一的向量库名称 |
| `source_path` | 相对 `/source` 的原始路径 |
| `snapshot_path` | `lake` 内不可变副本的相对路径 |
| `sha256`、`byte_size` | 原文件和副本一致的内容指纹及大小 |
| `embedding_dim`、`record_count` | 文件头声明的维度；记录数是可选元数据，CLI snapshot 默认不扫描全量计数 |
| `model`、`model_version` | 调用方提供的向量模型元数据 |

分片号按 `source_path`、`name` 的顺序，从第一处两位分片匹配推断，规则为 `(?:^|[-_/])(\d{2})(?:[-_/.]|$)`。例如以下名称和路径都指向 `06`。

```text
entities-06=/source/rag_storage_shard_06/vdb_entities.json
```

推断出的分片必须存在于同一 Manifest。`build` 按分片流式读取不可变副本，生成 `staging/<snapshot>/shard-06/entity-vectors.parquet`，字段包括 dataset/shard/snapshot identity、`entity_key`、原始 record ID、`entity_name`、内容、来源 Chunk、`embedding`、`embedding_dim`、`model` 和 `model_version`。同一次 build 的每个分片内，所有记录维度必须一致，且必须与声明维度一致。跨分片维度一致性需要在上游检查和运维验收中确认；全局维度与 `LGP_EMBEDDING_DIMENSION` 不一致时不能启用向量索引查询。

向量库未纳入快照时图仍可构建，但实体 export 的 embedding 为空，无法形成有意义的语义召回。

启用 `LGP_SEMANTIC_SEARCH_ENABLED=true` 后，schema 会按
`LGP_EMBEDDING_INDEX_NAME`、`LGP_EMBEDDING_DIMENSION` 和 `cosine` 相似度创建
`Entity.embedding` 向量索引。查询 embedding 客户端要求响应维度精确匹配、所有值为有限数
且范数非零，并在发送 Neo4j 前归一化为单位向量。

在线召回使用四个候选排名列表。精确 ID/名称共用一个列表，当前 RRF 权重为 3.0；
approved Alias 为 2.5；全文为 1.0；语义向量为 1.2。RRF rank constant 为 60。结果保留
最高优先候选通道的 `match_reason`，不会把各通道的原始分数直接相加，也没有 LLM
reranker。语义通道未配置或单次请求/索引查询失败时，结果只使用非向量通道并在响应
`warnings` 中标记降级。

## 全局键

```text
entity_key = "e:" + SHA256(JSON([dataset_id, source_id]))
edge_key   = "r:" + SHA256(JSON([dataset_id, min(entity_a, entity_b), max(entity_a, entity_b)]))
```

`source_id` 是 GraphML 中的原始实体 ID。它保持大小写、空格和 Unicode 原样。不同 `dataset_id` 的同名 ID 不会跨 namespace 合并。

边是逻辑无向关系。Neo4j 物理方向固定为较小端点指向较大端点，查询使用无方向关系模式。自环也使用同一键规则。

## 节点归并

同一 `entity_key` 的跨分片出现记录按以下规则生成显示属性。

| 属性 | 规则 |
|---|---|
| `source_id` | 集合并集，出现冲突时导出冲突报告 |
| `name` | 确定性排序后的首值，所有值可回溯到分片 |
| `entity_type` | 确定性排序后的首值，同时保留 `entity_types_json` |
| `description` | 确定性排序后的首值，冲突值进入报告 |
| `source_shards_json` | 当前全部分片来源的排序 JSON |
| `degree` | 唯一无向边计算得到的全局 Degree |
| `evidence_count` | 当前快照中独立 `(shard_id, chunk_id)` 实体证据数 |
| `embedding` | 当前实体在向量 Parquet 中的一条确定性向量；没有匹配时为空 |

归并不会把同类名称视为同一实体。`E. coli` 与 `Escherichia coli` 仍是两个节点，除非后续人工审核建立 Alias。

多个向量记录映射到同一 `entity_key` 时，ledger 以 `(shard_id, record_id, entity_name)` 排序并选择第一条。Neo4j 实体 CSV 的头字段是 `embedding:double[]`，数组以分号分隔。向量模型和版本来自 Manifest。

## 关系归并

同一 `edge_key` 的所有出现记录生成一条全局关系。

| 属性 | 规则 |
|---|---|
| `occurrence_count` | 支持该边的分片数 |
| `source_shards_json` | 当前全部支持分片的排序 JSON |
| `description` | 确定性排序后的首值，冲突值进入报告 |
| `keywords` | 出现值去重并保留 |
| `average_weight` | 当前出现的数值权重平均值 |
| `evidence_count` | 独立 `(shard_id, chunk_id)` 关系证据数 |

`occurrence_count` 是分片出现数，不是论文数、独立事实数或置信度。

Neo4j 导入 CSV 在计数和 Degree 的列名上使用 `:long`，在平均权重和 Alias 置信度的
列名上使用 `:double`，使过滤与排序按数值执行。

## Evidence

每个支持实体或关系的 Chunk 生成 `EvidenceRef`。

| 字段 | 含义 |
|---|---|
| `shard_id` | 来源分片 |
| `object_kind` | `entity` 或 `relation` |
| `object_key` | `entity_key` 或 `edge_key` |
| `chunk_id` | 分片内原始 Chunk ID |
| `document_id` | 文本块关联文档 |
| `status` | `resolved`、`unresolved` 或 `missing_chunk` |
| `mapping_source` | `authoritative` 或 `graphml_fallback` |

API 返回证据时按 `(shard_id, chunk_id)` 去重。`chunk_id` 本身不假定跨分片全局唯一。

质量审计把实体证据状态规范为 `missing`、`fallback`、`unresolved` 和 `resolved`。`graphml_fallback` 表示来源索引没有给出权威映射，只能使用 GraphML 侧引用，必须作为降级证据可见。构建报告分别记录 complete、fallback、missing、empty、unresolved 和 resolved 数量及诊断。

## Alias

Alias 是独立 `EntityAlias` 节点和 `HAS_ALIAS` 关系。ledger 中的 `alias_candidates` 保留全部审核状态，事实层生成的 `aliases.csv` 只导出当前实体可用的 `approved` Alias 节点，`relationships.csv` 只导出对应的 `approved` `HAS_ALIAS` 关系。

| 字段 | 约束 |
|---|---|
| `alias` | 非空；项目搜索使用 `lower(trim(alias))` 规范化，`EntityAlias` 投影按 `(dataset_id, normalized_alias)` 唯一 |
| `source` | 非空来源说明 |
| `relationship` | `exact`、`abbreviation`、`broader`、`narrower` 或 `related` |
| `confidence` | 0 到 1 |
| `review_status` | `candidate`、`approved` 或 `rejected` |

`aliases.csv` 的列契约为 `id:ID,:LABEL,dataset_id,alias,plain_alias,graph_version`。Alias ID 由 `(dataset_id, normalized_alias)` 确定性生成，`EntityAlias` 的唯一键为 `(dataset_id, alias)`；同一个规范化 Alias 可连接多个独立实体。`HAS_ALIAS` 行位于 `relationships.csv`，携带 `source`、`relationship`、`confidence` 和 `review_status=approved`。

首次 CSV 导入必须同时提供 `entities.csv`、`aliases.csv` 和 `relationships.csv`。搜索别名召回只接受 `approved`。Alias 不触发实体物理合并，也不迁移原有边。

`scripts/deployment/alias_recovery.py` 使用另一份七列 CSV 备份完整审核记录：`dataset_id,entity_key,alias,source,relationship,confidence,review_status`。`export` 备份全部状态，`replay` 恢复全部状态，`reconcile` 只修复 fail-closed 投影标记指向的一条 Alias。

## 审计与隔离状态

质量审计实体至少暴露以下状态。

| 字段 | 含义 |
|---|---|
| `evidence_status` | `missing`、`fallback`、`unresolved` 或 `resolved` |
| `has_conflicts` / `conflicts` | 名称、类型、描述、来源分片或关键词冲突 |
| `review_status` | `unreviewed`、`needs_review`、`approved` 或 `quarantined` |
| `review_reason`、`reviewed_by`、`reviewed_at` | 最近审核元数据 |
| `quarantined`、`quarantine_status`、`quarantine_reason`、`quarantined_at` | 可逆隔离元数据 |

`quarantined` 实体仍保留在图中，仍可按 ID/名称查询并参与审计。解除隔离写回 `needs_review` 或调用方指定的恢复状态。隔离不是删除，也不会改变 Degree、边、来源分片或证据。

这些人工审核字段当前只存放在 Neo4j，不由 Manifest、Parquet 或 Alias 七列 CSV 导出。从事实层重建 Neo4j 时，需要从已验证的 Neo4j backup 恢复，或重新执行审核。

## 变更语义

当前只接受 `FULL_SNAPSHOT`。对于某个分片，当前完整集合中消失的记录表示该分片撤回贡献。全局实体或边只有在所有分片都不再支持时才消失。

| 变更 | 顺序 |
|---|---|
| 关系新增或修改 | 删除受影响旧边后按 ledger 最新期望状态重建 |
| 实体属性修改 | 写入 ledger 中的最新确定性归并值 |
| 分片删除实体 | 若其他分片仍支持则保留，否则删除实体 |
| 节点仍有来源但失去全部边 | 保留为 Degree 0 |

Degree 0 和 Degree 1 是当前图谱的一等审计状态。它们会出现在 `GraphState` 计数中，默认包含在 `/api/quality/entities`，并可通过精确搜索和实体详情进入。分片撤回只删除全局期望集合中已没有任何当前分片支持的实体。

过期快照不能覆盖更新的当前快照。同一 `(dataset_id, shard_id, snapshot_id, payload_hash)` 只能生成一个有效批次。

## 验收字段

全量基线使用以下值。若不一致，先调查命名空间、自环、缺失端点、关系方向或解析规则。

| 指标 | 基线 |
|---|---:|
| 分片节点记录 | 2,385,474 |
| 全局唯一节点 | 1,638,436 |
| 分片边记录 | 3,335,756 |
| 全局唯一无向边 | 3,103,803 |
| 重复边记录 | 231,953 |
| 孤立节点 | 308,938 |
| Degree 1 节点 | 748,980 |
| 连通分量 | 348,137 |
| LCC 节点 | 1,233,880 |
| 最高 Degree | 10,748 |
