# R0–R3 离线检索评测

该目录记录评测输入和输出契约。仓库不附带真实冻结题集、R0 上游结果或本轮真实指标，`config.example.json` 只用于说明路径和预算。评测输出目录一旦存在就会拒绝覆盖，运行产物不会写入现有 06 发布目录。

## 所需输入

评测器读取一个已验收的冻结单分片目录和对应层级目录。两者必须包含同一
`dataset_id`、`graph_version`、`shard_id` 和 `snapshot_id`，并通过 Manifest
中登记的文件哈希与行数校验。所有 JSON 输入使用严格解析，拒绝重复 key、
`NaN` 和 `Infinity`。

| 目录 | 必需文件 |
|---|---|
| `frozen_dir` | `manifest.json` 或同字节的 `frozen-manifest.json`、`chunks.parquet`、`entities.parquet`、`relationships.parquet`、`evidence_refs.parquet`、`aliases.parquet` |
| `hierarchy_dir` | `manifest.json`、`frozen-manifest.json`、`hierarchy_nodes.parquet`、`community_membership.parquet` |

相对路径以配置文件所在目录为基准。`hierarchy freeze` 会生成同字节的 `manifest.json` 与 `frozen-manifest.json`。评测器兼容旧目录，但两份清单同时存在时必须一致。

R1 只执行冻结 Chunk 的 BM25，不调用实体、关系或社区检索。R2 与 R3 使用相同的候选上限、Token 上限和超时上限。R2 合并文本与一跳关系候选，R3 从同一图预算中划出社区配额。三个通道分别去重后使用确定性加权 RRF，权重为文本 1.0、图 1.2、社区 1.5，rank constant 为 60。RRF 在配额截断后执行，因此社区通道不会被前 10 条文本结果整体挤出。超时发生在阶段边界时，不再启动后续通道，并在逐题结果中记录 `timed_out=true`。

精确 ID、名称和 approved Alias 使用同一套查找规范化：先去除首尾空白，
执行 Unicode casefold，再把内部连续空白折叠为单个空格。Alias 投影仍只读取
`review_status=approved` 的行。

## 题集契约

`questions` 是 UTF-8 JSONL，每个非空行对应一个对象。

```json
{"query_id":"q-001","query":"Does phage alpha bind the host receptor?","category":"local_relation","split":"test","answerable":true,"expected_evidence_refs":["06:chunk-a"],"expected_entity_ids":["entity-alpha"],"cluster_id":"paper-a"}
```

| 字段 | 约束 |
|---|---|
| `query_id` | 全题集唯一，最长 128 字符 |
| `query` | 1–300 字符 |
| `category` | `exact_alias`、`isolated_leaf`、`local_relation`、`multi_hop`、`global`、`unanswerable` |
| `split` | `dev` 或 `test` |
| `answerable` | 不可回答题不得提供 gold evidence |
| `expected_evidence_refs` | Chunk 引用格式为 `<shard_id>:<chunk_id>` |
| `expected_entity_ids` | Gold 实体 ID 元组 |
| `cluster_id` | `global` 与 `multi_hop` 的冻结 `test` 题必须提供；其他题建议提供。相同值不得同时出现在 `dev` 和 `test` |

首批使用 96 道 `dev` 题校准查询和标注，再冻结独立的 144 道 `test` 题。六类各占相同比例。Gold Chunk 和实体必须能在冻结表内解析。R2 与 R3 的门禁只统计冻结 `test` 中 `global` 和 `multi_hop` 题，并要求至少 16 个独立文献簇。R3−R2 的 Evidence Recall@10 聚类 bootstrap 95% 下界必须达到 `0.03`。冻结 `test` 中 `exact_alias` 的实体召回和不可回答题的弃权率不能回退，`dev` 回归不参与放行判定。

任一符合门禁条件的 `global` 或 `multi_hop` 测试题缺少 `cluster_id` 时，
门禁返回 `insufficient_evidence`，不会把空聚类或查询 ID 当作独立样本。
冻结测试集缺少 `exact_alias` 或不可回答题，或没有已批准 Alias 可测时，
同样保留结构输出并返回覆盖不足状态。

## R0 外部结果契约

`groups` 含 `R0` 时必须提供 `r0_results` 和
`r0_results_question_set_sha256`。后者是 `questions` 原始 JSONL 全部字节的
小写 SHA-256，必须与评测器计算值完全一致。该绑定防止同一 `query_id`
在不同题集版本间被误配到旧的上游结果。平台不会伪造或代理上游 LightRAG R0
查询，只读取已绑定同一冻结题集的输出。

```json
{
  "groups": ["R0", "R1", "R2", "R3"],
  "questions": "questions.jsonl",
  "r0_results": "r0-results.jsonl",
  "r0_results_question_set_sha256": "<questions.jsonl 的 SHA-256>"
}
```

仓库中的 `config.example.json` 使用显式的 64 个零作为待替换摘要。正式运行
前必须用所选 `questions.jsonl` 的实际 SHA-256 替换，否则 R0 校验会拒绝启动。

```json
{"query_id":"q-001","evidence_refs":["06:chunk-a"],"entity_ids":["entity-alpha"],"context_tokens":420,"latency_ms":185.4,"timed_out":false}
```

每个冻结 `query_id` 必须恰好出现一次，不允许未知 ID。证据数量不得超过
`context_candidates`，上下文 Token 不得超过共享 `context_tokens` 预算。每个
展示的 Chunk 引用必须能在冻结 `chunks.parquet` 中解析，每个 `entity_ids`
元素必须能在冻结 `entities.parquet` 中解析。`timed_out` 默认 `false`，
记录后参与统一超时指标，超时题不计为正确弃权。缺行、重复、未知 ID、悬空
引用或预算超限都会使配置校验失败。

## 运行

```sh
kgctl evaluate-rag \
  --config docs/experiments/r0_r3/config.example.json \
  --output /offline/results/r0-r3-run
```

输出目录包含：

| 文件 | 内容 |
|---|---|
| `queries.jsonl` | 实际读取的冻结题集字节副本 |
| `r0_results.jsonl` | 使用 R0 时的外部结果字节副本 |
| `query_results.jsonl` | 每个 group、query 的候选、通道来源、空召回、超时、指标、上下文和延迟 |
| `run_config.json` | 数据集、版本、分片、组、预算，以及配置、两份 Manifest、题集、冻结表、层级表和可选 R0 结果的哈希 |
| `metrics.json` | 聚合指标、分通道召回、空召回率和 R2/R3 gate |
| `manifest.json` | 上述产物的 SHA-256 |

`metrics.json` 中 `gate.status` 为 `pass`、`fail`、`insufficient_evidence` 或 `not_applicable`。`retrieval_empty_rate` 只统计可回答题，`correct_abstention_rate` 只统计不可回答题。没有真实冻结题集时只能验证实现和契约，不能报告研究结论。

## 精确搜索剖析

`GET /api/entities/search?q=<query>&limit=20&profile=true` 会启用一次性的服务端阶段剖析。响应中的 `profile` 包含：

- `phases`，记录 exact、fallback、alias、fulltext、semantic、fusion、serialization 和 version check 等阶段的耗时、记录数和状态。
- `total_server_ms`，服务器端总耗时。
- `graph_version`，请求期间使用的图版本。
- `version_consistent`，首尾版本检查是否一致。

默认不采集剖析。读取 HTTP 基准时使用
`scripts/deployment/benchmark_pilot_http.py` 的 `--base-url` 和
`--transport-label`，分别测直连和隧道。脚本覆盖精确 source ID、精确名称、
首个 approved Alias、未命中和邻居、总览场景，并聚合每个搜索场景的服务端阶段耗时。
`--base-url` 只接受不含路径、userinfo、query 或 fragment 的 HTTP(S) origin。
报告中的执行命令会保存规范化 origin，且不记录请求凭据。若所选实体的名称
规范化后等于 source ID，或没有与 ID 和名称不同的 approved Alias，报告会将
对应覆盖标记为 `unavailable`，不会替补一个归因相同的用例。

`--output` 文件必须尚不存在，避免覆盖历史基线或另一个并发运行结果。复测时
使用新的文件名并在报告中记录直连、SSH 隧道和采样时间。旧报告中的 1.91 秒
只代表当时单一精确命中用例的 P95。
