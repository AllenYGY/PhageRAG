# 证据约束的社区报告

社区报告是独立语义投影，不写入事实图，也不改变 `Entity`、`RELATED_TO` 或原始层级分配。只有能够定位到冻结 Chunk、且 `quoted_span` 是 Chunk 原文精确子串的 claim 才会进入 API 和 V2 界面。

## 输入

报告必须与一套已验收的冻结单分片层级使用相同的 `dataset_id`、`graph_version`、`hierarchy_version` 和 `snapshot_id`。

| 输入 | 用途 |
|---|---|
| `frozen-manifest.json` | 校验冻结文件身份、行数和 SHA-256 |
| `chunks.parquet` | 保存原文、文档 ID、处理状态和文本哈希 |
| `evidence_refs.parquet` | 将 Chunk 映射到实体或关系 |
| `hierarchy_nodes.parquet` | 校验报告目标是层级中的有效分组 |
| `community_membership.parquet` | 校验层级成员覆盖 |
| `manifest.json` | 校验层级、图、冻结清单和产物的版本与哈希 |

可用环境变量：

```dotenv
LGP_COMMUNITY_REPORTS_PATH=/app/var/community-reports/current/reports.jsonl
LGP_COMMUNITY_REPORTS_FROZEN_DIR=/app/var/frozen-06
LGP_COMMUNITY_REPORTS_HIERARCHY_DIR=/app/var/hierarchy/current
```

三个路径必须同时配置。未配置时 `/api/community-reports/{target_id}` 返回 404。

## JSONL 契约

每个非空行是一个报告对象，所有行必须使用同一组版本。`target_id` 必须唯一且存在于冻结层级。

```json
{"summary_version":"summary-1","graph_version":"final-pilot-06-v1","hierarchy_version":"h-d1c387656e78885d3437a582","target_id":"community-1","title":"Grounded community topic","claims":[{"text":"Phage alpha binds the host receptor.","evidence_refs":["chunk-a"],"quoted_span":"binds the host receptor"}]}
```

`evidence_refs` 可以写成 Chunk ID 字符串，也可以写成更严格的 selector：

```json
{"chunk_id":"chunk-a","document_id":"doc-a","object_kind":"entity","object_key":"entity-alpha"}
```

校验器要求：

- `quoted_span` 在目标 Chunk 原文中逐字出现，不做大小写折叠或近似匹配。
- `chunk-a` 的 `document_id` 和 `text_sha256` 与冻结 Chunk 行一致。
- 指定 `object_key` 时，Chunk 必须通过 `evidence_refs.parquet` 映射到对应实体或关系。
- 只有 `processed` 或 `resolved` Chunk 可用于支持 claim。
- 重复 JSON key、重复 target、重复 claim、过期版本或缺失目标都会使整个 bundle 校验失败。
- 单条 claim 无法定位时会被移除。一个报告的 claim 全部被移除后保留为 `abstained`，API 不返回任何摘要主张。

## 校验

```sh
kgctl community-reports validate \
  --reports /app/var/community-reports/current/reports.jsonl \
  --frozen /app/var/frozen-06 \
  --hierarchy /app/var/hierarchy/current \
  --output /offline/community-report-validation.json
```

输出记录 `graph_version`、`hierarchy_version`、`summary_version`、冻结与层级清单哈希、目标数、报告数和 grounded/abstained 数。成功只证明报告满足当前输入契约，不证明摘要的科学正确性。

## API 状态

`GET /api/community-reports/{target_id}`：

| 状态 | 含义 |
|---|---|
| `grounded` | 当前版本有效，至少一条 claim 通过证据校验 |
| `abstained` | 报告存在，但没有 claim 通过校验，`claims` 为空 |
| `missing` | 层级目标存在，但尚未发布报告 |
| `stale` | 报告经过校验，但构建时图版本与当前发布图不同；保留只读展示 |
| 404 | 服务未配置报告，或目标不在冻结层级 |
| 503 | bundle 文件不可用或校验失败 |

当前版报告的证据链接使用 `/api/entities/{object_key}/evidence` 或 `/api/relationships/{object_key}/evidence`。stale 报告仍展示文档与 Chunk 标识，但不提供指向当前图的导航链接，避免把不同图版本的证据冒充为该历史 claim 的来源。V2 不会把服务端 `detail`、原始 LLM 输出或未校验 claim 当作摘要展示。

## V2 界面

打开 `/?view=hierarchy`，逐层进入一个社区后，界面会请求对应报告并显示：

- 已验证标题、claim 文本和逐字引用片段。
- 当前版报告为每个 claim 提供实体或关系证据链接；stale 报告只显示证据标识。
- graph、hierarchy、summary 版本。
- `缺少可核查摘要`、`尚未发布`、只读历史版本和加载失败状态。

当前仓库中的真实 06 层级目录旁没有与同一层级匹配的 `chunks.parquet` 和 `evidence_refs.parquet`，因此没有附带真实 06 报告 bundle。测试使用的 fixture 只验证契约，不能作为真实社区摘要结果。
