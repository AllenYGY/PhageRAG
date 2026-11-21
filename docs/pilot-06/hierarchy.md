# 06 多层社区与证据实验

输入为已发布的 `final-pilot-06-v1`。冻结步骤核对 Ledger 登记的清单与源文件校验和，再使用一次只读 DuckDB 事务导出实体、规范化边、证据映射、Chunk 和别名审核视图。随后与快照 GraphML 的规范节点与边键逐项对账。运行环境应能以只读方式访问试点 Ledger 和快照湖，输出目录使用独立的可写存储。

```sh
kgctl hierarchy freeze \
  --ledger /app/var/lightrag-ledger.duckdb \
  --snapshot-manifest /app/var/lake/manifests/lightrag-biomedical/final-pilot-06-v1.json \
  --graph-version final-pilot-06-v1 --shard 06 \
  --expected-nodes 290075 --expected-edges 407568 \
  --output /offline/frozen

kgctl hierarchy build \
  --frozen /offline/frozen --output /offline/results --sweep
```

冻结步骤会同时生成同字节的 `manifest.json` 与 `frozen-manifest.json`。旧调用方可以继续读取任一名称，但两者同时存在时，读取器要求内容完全一致。

构建阶段只读 `/offline/frozen`，可以在无网络的隔离环境中运行。当前实现使用固定版本 igraph 的递归 Leiden，每个子社区从父社区的诱导子图计算。单次运行使用同一分辨率，`--sweep` 独立比较 3 个分辨率和 3 个种子。默认产物取预置的 `resolution=1.0`、`seed=23`，供后续 dev 评测使用。它与 Neo4j GDS 的中间层输出是不同的算法实现。

| 产物 | 内容 |
|---|---|
| `manifest.json` | 固定 graph、shard、snapshot 和 hierarchy 版本，记录算法、代码及产物 SHA-256 |
| `community_membership.parquet` | 全部实体的分量、终端社区、度数和 Core。未聚类组件保留自身作为终端 |
| `hierarchy_nodes.parquet` / `community_edges.parquet` | 层级父子关系、成员数和同层跨社区连接 |
| `evidence_samples.jsonl` | 按 8/8/8/6 配额抽样的代表目标。包含有界的内部与边界关系和版本绑定证据引用 |
| `validation.json` | 全量覆盖、层级质量、样本配额、原文核对、同配置重放和种子比较。数学上未定义的指标记录为 `null` |
| `runtime.json` | 单次运行的用时与峰值 RSS，随机器负载变化，独立于可复现产物的内容哈希 |

构建在私有输入副本上检查冻结文件哈希、全量节点覆盖和小度数覆盖，并重复生成层级与证据样本。样本配额或可用证据不足时退出，保留独立的冻结输入供排查。已安装产物不可覆盖，同配置的独立重放应使用另一个输出目录。实验产物由离线清单登记，现有服务继续读取已发布的图和单层分析。

## 真实 06 验收

- 图版本 `final-pilot-06-v1`，分片快照 `274a1ae883fc93b77e85`。290,075 个节点和 407,568 条边与源 GraphML 的规范键零差异。层级覆盖全部实体，其中含 55,521 个孤立实体和 136,871 个 Degree 1 实体。
- 层级版本 `h-d1c387656e78885d3437a582`。包含 65,477 个连通分量及 3 层社区，社区数依次为 446、2,606、14,412。相同种子重放的成员、父子关系、聚合边和证据包均一致。9 组参数运行用时约 103 秒，进程峰值 RSS 约 1.80 GiB，含输入复制、同种子重放及证据抽样。
- 最大连通分量上的终端划分跨种子有明显变化。默认分辨率 1.0 下，ARI 为 0.642–0.655，NMI 为 0.937–0.940。UI 粒度与默认参数仍需结合 dev 任务验证。
- 30 个样本按 8/8/8/6 配额生成，共 299 次引用，涉及 90 个不同 Chunk。独立从冻结源文本 KV 重新定位全部 90 个 Chunk，文档 ID 和文本哈希均匹配。当前抽样池中零证据候选数为零，弃权案例仍需在后续评测中单独构造或标注。

[冻结清单](../../var/hierarchy-06-v11/frozen-verified-manifest.json) · [层级清单](../../var/hierarchy-06-v11/results-verified/h-d1c387656e78885d3437a582/manifest.json) · [验收报告](../../var/hierarchy-06-v11/results-verified/h-d1c387656e78885d3437a582/validation.json) · [证据包](../../var/hierarchy-06-v11/results-verified/h-d1c387656e78885d3437a582/evidence_samples.jsonl)

当前本地输入就绪检查记录在 [RAG 输入就绪报告](rag_input_readiness.json)。清单和层级已经通过哈希绑定，但五个冻结表不在当前工作区，因此真实 R0–R3 与社区报告生成保持阻塞。

## HTTP 性能基线

通过现有 SSH 隧道采集 600 次有效暖缓存请求，每条路由测试串行和最多两个在途请求两种模式。两种模式下，当时的精确命中用例 P95 为 1.91 / 1.89 秒，首批邻居 P95 为 0.38 / 0.48 秒，总览 HTTP P95 为 0.38 / 0.41 秒。精确命中高于 0.8 秒的实验目标。该历史报告还没有精确名称、approved Alias、未命中、直连和分期耗时结果。

新版脚本分别记录精确 source ID、精确名称、首个 approved Alias、未命中和原有邻居、总览场景，并从 `profile` 聚合服务端阶段 P50/P95：

```sh
.venv/bin/python scripts/deployment/benchmark_pilot_http.py \
  --samples 100 --base-url http://<origin>:<port> \
  --transport-label direct \
  --output docs/pilot-06/http_performance_rerun-direct.json
```

`--base-url` 不得包含路径、请求凭据、query 或 fragment，`--output` 指向的文件
必须尚不存在。精确名称或 approved Alias 覆盖不满足独立规范化条件时，报告会
明确标记 `unavailable`。隧道复测同样使用新的输出文件，并把
`--transport-label` 改为实际的 SSH 隧道描述。不要改动旧基线文件，使用独立
输出对比。
