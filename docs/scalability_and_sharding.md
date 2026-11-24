# 数据库可扩展性与新分片创建策略

本文档定义 PhageRAG 上游 LightRAG 分片（`shards/00..07+`）与下游查询平台（DuckDB + Neo4j）的容量边界、新分片创建时机及扩容演进路径。

---

## 一、当前规模基线（`00–07`）

- 合并前：8 个独立 LightRAG NetworkX + NanoVectorDB 分片。
- 全量合并（`full-pilot-00-07-v1`）：1,638,436 实体、3,103,803 关系（含 308,938 个 `degree = 0` 孤立实体）。
- 过滤孤立点（`--min-degree 1`）：**1,329,498 实体、3,103,803 关系**，连通分量从 348,137 降至 ~39,199。
- 查询表现：50 节点 / 100 关系 / 2 跳 P95 ≈ 524 ms；离线全量构建 33 分钟、Neo4j 离线 CSV 导入 1.6 分钟。

---

## 二、上游 LightRAG 新分片创建时机（Sealed / Append-Only 策略）

### 为什么不继续往 `00–07` 均摊写入？
如果对现有 `00–07` 持续追加写入：
1. 8 个分片的 GraphML 哈希都会变化，导致 `kgctl snapshot` 和 `kgctl build` 必须重新扫描全部 8 个分片；
2. 已有分片的 NetworkX 内存占用和重启加载时间持续恶化；
3. 无法低成本回滚单批新入库文献。

### 推荐策略：封存旧分片 + 追加活跃分片
1. **封存 `00–07`**：将现有 8 个分片设为 `sealed`（只读，继续参与 8+ 分片并发 RAG 查询）。
2. **开辟活跃写入分片 `08`**：所有新增去重后的文献统一路由到当前活跃分片 `08`。
3. **触发封存并创建下一个分片（`09`, `10`...）的定量阈值**：

| 维度 | 软阈值（`PREPARE_NEW_SHARD`） | 硬上限（`SEAL_NOW`） | 工程依据 |
|---|---:|---:|---|
| 单分片实体数 | `250,000` | `350,000` | NetworkX + GraphML 反序列化与内存线性增长 |
| 单分片 GraphML 体积 | `500 MB` | `800 MB` | 影响服务重启、快照拷贝与下游构建耗时 |
| 单分片入库文档数 | `8,000` | `12,000` | 控制 NanoVectorDB 内存与去重清单规模 |
| 单分片常驻内存 RSS | `6 GiB` | `8 GiB` | 防止多进程同机 OOM |
| 单分片查询 P95 延迟 | `5 s` | `10 s` | 避免拖累多片并发 fan-out 长尾延迟 |

满足**任意一项硬上限**时立即封存当前活跃分片并创建下一个编号分片；达到软阈值时即可提前准备新分片目录和端口。

### 自动化巡检命令

```bash
kgctl shard-capacity \
  --source-root /home/zczhao/LightRAG-main/shards \
  --ledger /app/var/lightrag-ledger.duckdb \
  --dataset lightrag-biomedical
```

命令输出每个分片的实体数、关系数、文档数、GraphML 体积以及 `OK / PREPARE_NEW_SHARD / SEAL_NOW` 判定，并直接给出建议的 `next_shard_id`（例如 `08`）。

---

## 三、新增分片 `08` 的标准操作流程（SOP）

1. **创建分片存储目录与服务端口**：新建 `rag_storage_shard_08`，分配下一个端口（如 `9658`）。
2. **去重并写入新分片**：先执行全局去重清单比对（跨 `00–07` + `08` 去重），仅将新文献导入 `08`。
3. **更新 RAG 查询网关**：在 `rag_query_gateway.py` 环境变量中通过 `GATEWAY_SHARD_URLS` 或 `GATEWAY_SHARDS=9` 注册新分片并重启网关，随后通过 `GET /api/rag/health` 确认 `9/9` 在线。
4. **下游平台增量同步**：
   - 运行 `kgctl snapshot --shards 00,01,02,03,04,05,06,07,08 ...`（封存分片哈希不变）。
   - 运行 `kgctl build --min-degree 1 ...` 生成增量 `ChangeSet` 批次。
   - 运行 `kgctl sync` 将新增节点与边幂等写入 Neo4j 并完成计数核验。
   - 重算离线 `kgctl analyze` 与 `kgctl hierarchy build-published` 产出新版拓扑与层级包。

---

## 四、下游 Neo4j 与平台演进路线

| 规模阶段 | 实体规模（`degree > 0`） | 存储与查询架构 | 关键治理动作 |
|---|---:|---|---|
| **阶段 1（当前）** | `1.3M – 5M` | 单机 Neo4j Community + DuckDB + 静态分析/层级包 | 使用 `--min-degree 1` 去除孤立点；调整 `heap=4-8G` / `pagecache=8-16G`；采用 `kgctl sync` 增量更新；使用离线 `topology.json` 避免实时统计扫库 |
| **阶段 2（中期）** | `5M – 15M` | Neo4j 主库 + 独立向量库（Qdrant，与 `domain-kg` 收敛） | 为高频 `source_shards` 筛选建立预聚合投影或分片索引（消除当前 13–16s 全量分片筛选慢查询）；按领域拆分高写入子库 |
| **阶段 3（远期）** | `> 15M` | 多逻辑 KG 联邦（`domain-kg` 统一编排） | 按生物医学子主题拆分独立 KG 实例，通过 `domain-kg` MCP + HTTP 网关做跨库联邦检索与权限隔离 |
