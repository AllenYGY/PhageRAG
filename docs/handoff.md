# PhageRAG 项目交接

更新于 2026-11-24（香港时间）。当前可访问的 00–07 全量服务是 `lgp-full-v1`，发布图版本为 `full-pilot-00-07-v1`。接手先建立 SSH 隧道，再用 `/ready` 确认图版本。

## 项目做什么

PhageRAG 将上游 LightRAG 的 GraphML 和 KV 证据封存为不可变分片快照，用 Parquet 保存实体和关系的出现记录，用 DuckDB 台账跟踪快照与发布版本，再按原始实体 ID 合并成可重建的 Neo4j 查询图。FastAPI 提供有预算限制的图查询，React 和 Sigma.js 提供实体探索、社区总览、层级下钻、连通分量、质量审计及原文证据浏览。上游知识抽取和正式 RAG 仍由 LightRAG 负责。 [项目 README](../README.md) · [系统架构](architecture.md) · [数据契约](data_contract.md)

当前发布图合并了 `00`–`07` 八个分片，共 **1,638,436 个实体、3,103,803 条关系**，其中 308,938 个孤立实体。实体和关系保留来源信息。浏览器可在质量审计和连通分量索引输入 `00,07`，匹配来自任一所选分片的实体。新分片由运维通过 `kgctl` 快照、构建、核验和发布，页面读取服务当前发布的图。 [全量迁移与验收](full-pilot-00-07/README.md) · [浏览器功能说明](explorer.md)

## 连接服务器

需要已获授权的 SSH 账号和公钥。现用 SSH 别名为 `zczhao`，主机地址是 `119.147.24.196`，SSH 端口是 `22`。服务器项目目录是 `/home/zczhao/lightrag-graph-platform`。已有别名的电脑可以直接登录。

```bash
ssh zczhao
```

未配置别名时，可以用下面的地址，按授权情况替换用户名。

```bash
ssh -p 22 zczhao@119.147.24.196
```

### 打开前端和 API

在自己的电脑运行下面的命令，浏览期间保持终端开启。未配置别名时可将末尾的 `zczhao` 替换为上面的 `用户名@主机地址`。

```bash
ssh -N -o ExitOnForwardFailure=yes \
  -L 127.0.0.1:19681:127.0.0.1:19681 zczhao
```

- [实体探索](http://127.0.0.1:19681/?view=query-subgraph) · [社区总览](http://127.0.0.1:19681/?view=overview) · [层级浏览](http://127.0.0.1:19681/?view=hierarchy)
- [FastAPI 接口文档](http://127.0.0.1:19681/docs) · [就绪状态](http://127.0.0.1:19681/ready) · [图谱统计](http://127.0.0.1:19681/api/graph/stats)

另开一个本地终端检查接口。`/ready` 应返回 HTTP `200`、`ready=true`、`graph_version=full-pilot-00-07-v1` 和 `sync_in_progress=false`。

```bash
curl -fsS --max-time 10 http://127.0.0.1:19681/ready
curl -fsS --max-time 25 http://127.0.0.1:19681/api/graph/stats
```

旧的 `19680` 曾用于 `final-pilot-06-v1` 单分片试点，本次复查未连通。本地 `19681` 已被占用时，可把 `-L` 里的第一个端口改为 `19682`，随后在浏览器和 `curl` 中使用本地 `19682`。

### 连接 Neo4j 和查看服务

需要直接查库时，在本地转发 Neo4j 的 HTTP 和 Bolt 端口。数据库凭据由维护者发放。

```bash
ssh -N -o ExitOnForwardFailure=yes \
  -L 127.0.0.1:17474:127.0.0.1:17474 \
  -L 127.0.0.1:17687:127.0.0.1:17687 zczhao
```

打开 [Neo4j Browser](http://127.0.0.1:17474/browser/)，连接地址填 `bolt://127.0.0.1:17687`。查看容器和日志时，在服务器上运行以下命令。

```bash
cd /home/zczhao/lightrag-graph-platform
docker ps -a --filter label=com.docker.compose.project=lgp-full-v1
docker logs --tail 100 lgp-full-v1-api-1
```

页面打不开时，先确认 SSH 隧道在监听，再查 `/live` 和 `/ready`。若 `/live` 返回 `200` 而 `/ready` 返回 `503`，查看响应里的 `detail`、`sync_in_progress` 和 API 日志，判断是图同步还是服务预热。 [恢复手册](recovery_runbook.md)

## 当前运行状态与问题

| 项目 | 2026-11-24 实测及待办 |
| --- | --- |
| 实体探索 | `CRISPR` 两跳查询返回 50 个节点、57 条关系。历史全量验收在相同请求预算下测得预热后 30 次 P95 为 524 ms。 |
| 连通分量丢失分片筛选 | **线上仍可复现，本地修复已通过验证，待部署。** 分量 `731` 按 `07` 筛选后在列表中计为 1 个节点，点开详情返回 5 个节点，其中 4 个来自其他分片。线上详情 API 只接收分量 ID 和节点、关系预算。本地前后端已改为沿用列表成功应用的分片，在截取画布节点前筛选。浏览器用测试数据验证了单分片、多分片和重置。 |
| 全量筛选耗时 | 一次 `07` 连通分量索引请求约 13 秒，一次 `00,07` 质量审计请求约 16 秒，两次均返回 HTTP `200`。如再次感觉页面卡住，先记录具体接口、参数和耗时。 |
| 最大社区下钻 | 此前发生过查询超时。当前分析版本为 `full-pilot-00-07-ranked-v1`，总览返回 250 个社区和 1,500 条聚合连接。本次社区 `61`（144,939 个实体）按 50 节点、100 关系的预算返回 HTTP `200`，耗时约 3.6 秒。 |
| 层级浏览冷启动 | 此前重启后的首次打开出现过 `504`。本次在已预热的服务上实测，根页、最大分量子页及其首个社区的子页均返回 HTTP `200`。根页覆盖 348,137 个分量，最大分量有 1,233,880 个实体。下次发布时仍需从重启开始验收。 |

分片回归可用下面两条线上 GET 请求复查。第一条在列表中查找分量 `731`。修复发布到当前图版本后，第二条应返回 1 个包含 `07` 来源的节点。

```bash
curl -fsS --max-time 25 \
  'http://127.0.0.1:19681/api/graph/components/cursor?limit=100&min_nodes=1&max_nodes=1&shards=07'
curl -fsS --max-time 25 \
  'http://127.0.0.1:19681/api/graph/components/731?node_limit=30&edge_limit=1&shards=07'
```

## 数据、代码与发布

| 位置 | 用途 |
| --- | --- |
| `/home/zczhao/LightRAG-main/shards` | 上游分片目录，在 API 容器内只读挂载为 `/source`。 |
| `/app/var/lake`、`/app/var/lightrag-ledger.duckdb` | 快照、Manifest 和发布台账。 |
| `/app/var/analytics`、`/app/var/hierarchy/full-pilot-00-07-v1` | 社区分析和当前全量版的层级结构包。 |
| [`src/lightrag_graph_platform/`](../src/lightrag_graph_platform/) | `kgctl`、导入、查询、分析与 FastAPI。分片详情修复涉及 `api.py` 和 `graph_store.py`。 |
| [`frontend/src/`](../frontend/src/) · [`tests/`](../tests/) | 前端视图和请求封装，以及后端回归测试。 |

首次导入采用 `kgctl snapshot` → `build` → 在新 Neo4j 卷导入 CSV → 核验并发布 `GraphState` → 生成同版分析和层级包。已有部署增量更新走 `kgctl sync`。只看单个分片时，可用 `snapshot --shards 06` 在隔离环境构建独立图版本。计划中的 `degree > 0` 版本也使用独立图版本和卷，当前全量版本继续保留孤立实体供审计。 [迁移手册](migration_runbook.md) · [恢复手册](recovery_runbook.md)

当前本地 `main` 的基线提交为 `aacd670`，工作区里还有图浏览和分片下钻的未提交变更。分片修复后，本地后端 299 项测试、前端 11 项测试、Ruff、mypy 和前端构建均通过。交接后优先整理这批变更，将前后端打入同一 API 镜像并在隔离部署验收，再检查分量 `731`、最大社区和层级冷启动。发布时以 `/ready` 的 `graph_version`、总览的 `analysis_version` 和实际挂载的层级包为准。 [后端分片回归测试](../tests/test_api.py)
