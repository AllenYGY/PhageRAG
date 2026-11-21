# 全量与增量证据校验

`kgctl scale validate` 校验三类独立报告，并将通过的报告转换为 `release-gate` 可消费的 `release_evidence`。它只验证报告自身的绑定、结构和断言，不重新执行 8 分片导入、数据库同步或回滚。校验器按 fail-closed 原则处理输入，拒绝重复 JSON key、`NaN`、`Infinity`、非对象根节点、未知字段、无时区时间戳和格式错误的 SHA-256。

## 三类报告

所有报告均为严格 JSON 对象，使用相同 `dataset_id` 和 `release_version`，`completed_at` 必须带时区，并以 `status=passed` 通过校验。

| 报告 | `report_type` | 证据类别 |
|---|---|---|
| `--full-report` | `full_verification` | 必须是 `live` |
| `--replay-report` | `incremental_replay` | 必须是 `synthetic` |
| `--rollback-report` | `rollback_drill` | `live` 或 `synthetic` |

### 全量报告

`full_verification` 必须覆盖 `00`–`07` 八个分片，不允许重复或额外分片，
每个分片必须通过并绑定产物 SHA-256。报告必须声明目标 `graph_version`、
`snapshot_version`、`observed_entities` 和 `observed_edges`。报告可包含
`expected_entities`、`expected_edges`，也可通过 CLI 的
`--expected-entities`、`--expected-edges` 提供期望值；报告和 CLI 至少要有
一侧提供期望值，且两处同时提供时必须一致。没有期望值时不能仅凭观测计数放行。

报告还必须逐项证明规范实体键、边键、属性、来源、孤立节点覆盖和 Chunk
回链的对账差异为零，并分别记录导入、投影、验证、索引四个阶段的耗时和
峰值 RSS。只写 `status=passed`、缺少任一阶段或任一对账数不为零都会阻塞。

```json
{
  "schema_version": 1,
  "report_type": "full_verification",
  "dataset_id": "lightrag-biomedical",
  "release_version": "release-1",
  "evidence_class": "live",
  "status": "passed",
  "completed_at": "2026-11-21T03:45:00Z",
  "graph_version": "g2",
  "snapshot_version": "s2",
  "expected_entities": 1638436,
  "expected_edges": 3103803,
  "observed_entities": 1638436,
  "observed_edges": 3103803,
  "integrity": {
    "entity_key_differences": 0,
    "edge_key_differences": 0,
    "attribute_differences": 0,
    "source_differences": 0,
    "isolated_node_differences": 0,
    "chunk_backlink_unresolved": 0
  },
  "stage_metrics": [
    {"stage": "import", "duration_ms": 120000, "peak_rss_bytes": 1073741824},
    {"stage": "projection", "duration_ms": 30000, "peak_rss_bytes": 536870912},
    {"stage": "verification", "duration_ms": 166000, "peak_rss_bytes": 1342177280},
    {"stage": "indexing", "duration_ms": 45000, "peak_rss_bytes": 805306368}
  ],
  "shards": [
    {"shard_id": "00", "status": "passed", "artifact_sha256": "<sha256>"},
    {"shard_id": "01", "status": "passed", "artifact_sha256": "<sha256>"},
    {"shard_id": "02", "status": "passed", "artifact_sha256": "<sha256>"},
    {"shard_id": "03", "status": "passed", "artifact_sha256": "<sha256>"},
    {"shard_id": "04", "status": "passed", "artifact_sha256": "<sha256>"},
    {"shard_id": "05", "status": "passed", "artifact_sha256": "<sha256>"},
    {"shard_id": "06", "status": "passed", "artifact_sha256": "<sha256>"},
    {"shard_id": "07", "status": "passed", "artifact_sha256": "<sha256>"}
  ]
}
```

### 增量重放报告

重放报告固定使用合成 `shard-08`，因此必须明确标记为
`evidence_class=synthetic`。`change_scales` 必须完整覆盖 `0.1`、`1`、`5`
三个变更百分比。`run_count` 至少为 2，两次最终状态哈希必须相同，并且都与
同一目标快照干净全量重建的最终状态哈希一致。键、属性、来源和可解析证据
差异必须全为零。报告同时声明以下断言：

- 已有实体新增来源会被合并。
- 重复边会被去重。
- 不一致属性会被拒绝。
- 删除一个来源后仍有来源支持的边会保留。
- 删除最后一个来源的边会被删除。
- 来源重新加入后边会恢复。
- 半途中断后的重试可恢复。
- 同一批次重复执行新增行数为零。
- 图版本变化后语义投影失效并重建，投影版本等于目标图版本。
- 旧摘要被正确失效。

```json
{
  "schema_version": 1,
  "report_type": "incremental_replay",
  "dataset_id": "lightrag-biomedical",
  "release_version": "release-1",
  "evidence_class": "synthetic",
  "status": "passed",
  "completed_at": "2026-11-21T03:50:00Z",
  "source_shard_id": "shard-08",
  "baseline_graph_version": "g1",
  "baseline_snapshot_version": "s1",
  "target_graph_version": "g2",
  "target_snapshot_version": "s2",
  "run_count": 2,
  "first_final_state_sha256": "<sha256>",
  "second_final_state_sha256": "<sha256>",
  "clean_rebuild_final_state_sha256": "<same-sha256>",
  "change_scales": ["0.1", "1", "5"],
  "differences": {
    "key_differences": 0,
    "attribute_differences": 0,
    "source_differences": 0,
    "evidence_differences": 0
  },
  "assertions": {
    "existing_entity_new_source_merged": true,
    "duplicate_edge_deduplicated": true,
    "inconsistent_attribute_rejected": true,
    "edge_retained_after_one_source_removed": true,
    "edge_deleted_after_last_source_removed": true,
    "edge_restored_after_source_readded": true,
    "interrupted_run_recovered": true,
    "same_batch_replay_added_zero_rows": true,
    "stale_summary_invalidated": true
  },
  "semantic_projection": {
    "invalidated": true,
    "rebuilt": true,
    "graph_version": "g2"
  }
}
```

重放必须从明确声明的 baseline 推进到不同的 target，图版本和快照版本都必须实际变化。全量报告的目标图、快照版本必须与重放报告的 target 相同。回滚报告必须从该 replay target 回到同一 replay baseline，重放加回滚因此形成完整版本链。

### 回滚报告

回滚报告必须从重放目标回到重放 baseline，恢复后的图、快照和语义投影版本
都要等于目标 baseline。除查询可读和语义投影失效/重建外，还必须声明
`/ready`、精确 ID、approved Alias、中英文层级、实体/关系证据回链均正常，
并确认上一套完整环境仍被保留，以支持再次回切。

```json
{
  "schema_version": 1,
  "report_type": "rollback_drill",
  "dataset_id": "lightrag-biomedical",
  "release_version": "release-1",
  "evidence_class": "synthetic",
  "status": "passed",
  "completed_at": "2026-11-21T03:55:00Z",
  "rollback_from_graph_version": "g2",
  "rollback_from_snapshot_version": "s2",
  "rollback_to_graph_version": "g1",
  "rollback_to_snapshot_version": "s1",
  "restored_graph_version": "g1",
  "restored_snapshot_version": "s1",
  "assertions": {
    "query_readable": true,
    "semantic_projection_invalidated": true,
    "semantic_projection_rebuilt": true,
    "readiness_ok": true,
    "exact_id_ok": true,
    "approved_alias_ok": true,
    "hierarchy_zh_ok": true,
    "hierarchy_en_ok": true,
    "evidence_backlinks_ok": true,
    "previous_environment_retained": true
  },
  "semantic_projection_graph_version": "g1"
}
```

## 运行

```sh
kgctl scale validate \
  --full-report /offline/scale/all_shards_verification.json \
  --replay-report /offline/scale/synthetic_shard08_replay.json \
  --rollback-report /offline/scale/rollback_acceptance.json \
  --expected-entities 1638436 \
  --expected-edges 3103803 \
  --output /offline/scale/scale-validation.json
```

成功返回 0，输出 `status=PASSED`、`evidence_mode`、
`full_verification_live`、`synthetic_reports` 和三类 `release_evidence`。
任何缺分片、缺阶段指标、非零数据差异、计数不一致、变更比例缺失、非幂等、
干净重建不一致、删除/恢复或回切功能断言缺失、版本链断裂或投影未重建都会
返回 1，并按稳定顺序输出 blocker。

通过时结果还包含 `dataset_id`、`release_version`、`graph_version`、`snapshot_version`。其中 `graph_version` 和 `snapshot_version` 来自全量报告，供发布门禁核对目标绑定。

## 进入发布门禁

推荐在门禁进程内直接重放三类报告校验，使发布决策不依赖外部提供的 `PASSED` JSON：

```sh
kgctl release-gate \
  --manifest /offline/release.json \
  --full-report /offline/scale/all_shards_verification.json \
  --replay-report /offline/scale/synthetic_shard08_replay.json \
  --rollback-report /offline/scale/rollback_acceptance.json \
  --expected-entities 1638436 \
  --expected-edges 3103803 \
  --max-evidence-age-hours 24 \
  --output /offline/release-decision.json
```

该模式在门禁内调用同一 `validate_scale_reports` 校验器，读取并哈希三类原始报告。输出的 `scale_validation_source=raw_reports`，`scale_validation_sha256` 是本次重算结果 JSON 字节的 SHA-256。

正式门禁不再接受单独传入的预校验结果：

```sh
kgctl release-gate \
  --manifest /offline/release.json \
  --max-evidence-age-hours 24 \
  --output /offline/release-decision.json
```

向正式 CLI 传入 `--scale-validation` 会以
`scale_validation_requires_raw_reports` 阻塞。只提供 manifest 中已有的
`PASSED` 证据声明时，会以 `missing_scale_validation` 阻塞。Python
`evaluate_release_manifest` 仍可校验完整 manifest，CLI 发布路径要求现场重放三类原始报告。

门禁不会仅凭 `status=PASSED` 放行。它还要求：

- `dataset_id`、`release_version`、`graph_version`、`snapshot_version` 与 manifest 中对应绑定完全一致。
- `full_verification_live=true`，全量报告不得由 synthetic 证据冒充。
- `evidence_mode=mixed`，即 live 全量证据与 synthetic 增量重放证据同时存在。
- `synthetic_reports` 至少包含 `incremental_replay`。
- `blocking_reasons=[]`，三类原始报告的 `release_evidence` 均可解析并通过门禁的证据版本、哈希和时间新鲜度检查。

CLI 输出 `scale_validation_sha256`，哈希本次门禁内生成的结果 JSON。发布决策的
`scale_validation.release_evidence` 内嵌三类原始报告的版本、状态、完成时间和
独立 SHA-256，便于审计时追溯每个报告；外层指纹只绑定本次校验结果。所有版本
字段会去除首尾空白，纯空白标识符按 malformed report 阻塞。manifest 或原始
报告无效时，命令以非零状态返回稳定 blocker，不把解析失败当成发布证据。

## 信任边界与真实证据

使用三类原始报告参数时，`release-gate` 会重新读取报告字节、哈希并执行完整契约校验，但不会重新执行全量导入、重放或回滚。正式发布不接受只凭历史 `scale-validation.json` 的放行。

发布流程应在同一受限离线环境内完成校验和门禁，并保存三项成果：

1. 三类原始报告及其 SHA-256。
2. 门禁内生成的 `scale-validation.json` 及其 `scale_validation_sha256`。
3. `release-decision.json` 和 manifest 哈希。

仓库中的测试使用合成报告覆盖校验和门禁契约。仓库尚未附带真实 00–07 全量对账、真实合成 `shard-08` 重放或真实回滚演练结果，不能把这些测试 fixture 当作规模实验已通过的证据。
