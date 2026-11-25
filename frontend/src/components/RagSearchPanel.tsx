import { FormEvent, useEffect, useState } from "react";

import { api } from "../api";
import { useLocale } from "../locale";
import type {
  DocumentLookupTarget,
  RagGatewayHealth,
  RagQueryMode,
  RagQueryResponse
} from "../types";
import { MarkdownRenderer } from "./MarkdownRenderer";
import "./rag-search.css";

interface Props {
  initialQuery?: string;
  onExploreSubgraph: (query: string) => void;
  onOpenDocument?: (target: DocumentLookupTarget) => void;
}

const MODES: RagQueryMode[] = ["mix", "hybrid", "local", "global", "naive"];

export function RagSearchPanel({ initialQuery = "", onExploreSubgraph, onOpenDocument }: Props) {
  const { t, formatNumber } = useLocale();
  const [health, setHealth] = useState<RagGatewayHealth | null>(null);
  const [healthLoading, setHealthLoading] = useState(false);
  const [query, setQuery] = useState(initialQuery);
  const [mode, setMode] = useState<RagQueryMode>("mix");
  const [topK, setTopK] = useState(3);
  const [submitting, setSubmitting] = useState(false);
  const [stageLabel, setStageLabel] = useState<string | null>(null);
  const [cachedHit, setCachedHit] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [result, setResult] = useState<RagQueryResponse | null>(null);

  const loadHealth = async () => {
    setHealthLoading(true);
    try {
      setHealth(await api.ragHealth());
    } catch {
      setHealth({
        configured: false,
        status: "unhealthy",
        shards_total: 0,
        shards_ok: 0,
        shards: [],
        detail: "Failed to check RAG gateway health"
      });
    } finally {
      setHealthLoading(false);
    }
  };

  useEffect(() => {
    void loadHealth();
  }, []);

  const handleSubmit = async (event: FormEvent) => {
    event.preventDefault();
    const cleaned = query.trim();
    if (cleaned.length < 2) return;
    setSubmitting(true);
    setStageLabel(t("正在提取检索关键词…", "Extracting search keywords…"));
    setCachedHit(false);
    setError(null);
    setResult(null);
    try {
      await api.ragQueryStream(
        {
          query: cleaned,
          mode,
          top_k: topK,
          include_subgraph_links: true
        },
        {
          onStatus: (stage) => {
            if (stage === "extracting_keywords") {
              setStageLabel(t("正在单次提取关键词…", "Extracting keywords once…"));
            } else if (stage === "querying_shards") {
              setStageLabel(t("正在并发检索已挂载分片…", "Querying mounted shards…"));
            }
          },
          onMeta: (meta) => {
            setCachedHit(Boolean(meta.cached));
            setStageLabel(t("正在流式生成回答…", "Streaming answer…"));
            setResult({
              ...meta,
              answer: "",
              elapsed_seconds: 0
            });
          },
          onChunk: (delta) => {
            setResult((prev) =>
              prev ? { ...prev, answer: `${prev.answer}${delta}` } : prev
            );
          },
          onDone: (info) => {
            if (info.cached) setCachedHit(true);
            setStageLabel(null);
            setResult((prev) =>
              prev ? { ...prev, elapsed_seconds: info.elapsed_seconds } : prev
            );
          }
        }
      );
    } catch (err) {
      setError(err instanceof Error ? err.message : t("检索失败", "RAG query failed"));
    } finally {
      setSubmitting(false);
      setStageLabel(null);
    }
  };

  const mountedIds = health?.shards.map((s) => `shard_${s.shard}`) ?? [];

  return (
    <section className="rag-panel" aria-label={t("多片并发 RAG 检索", "Multi-Shard Concurrent RAG Search")}>
      <div className="rag-status-bar">
        <div>
          <strong>
            {t("当前已挂载检索分片", "Mounted RAG Shards")}
            {health ? ` · ${health.shards_ok}/${health.shards_total} ${t("在线", "online")}` : ""}
          </strong>
          {mountedIds.length > 0 && (
            <div style={{ fontSize: "0.8rem", color: "var(--muted)", marginTop: 2 }}>
              {t(
                `已按当前服务器内存自动挂载：${mountedIds.join("、")}`,
                `Mounted on this host: ${mountedIds.join(", ")}`
              )}
            </div>
          )}
          {health?.detail && (
            <div style={{ fontSize: "0.8rem", color: "var(--muted)", marginTop: 2 }}>
              {health.detail}
            </div>
          )}
        </div>
        <div className="rag-shard-pills">
          {health?.shards.map((shard) => (
            <span
              key={shard.shard}
              className={`rag-shard-pill ${shard.ok ? "ok" : "bad"}`}
              title={shard.error || `${shard.elapsed_seconds ?? 0}s`}
            >
              shard_{shard.shard} {shard.ok ? "OK" : "ERR"}
            </span>
          ))}
          <button type="button" onClick={() => void loadHealth()} disabled={healthLoading}>
            {t("刷新分片状态", "Refresh shards")}
          </button>
        </div>
      </div>

      <form className="rag-form" onSubmit={(e) => void handleSubmit(e)}>
        <div className="rag-query-row">
          <input
            type="search"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder={t(
              "输入科研问题并发检索当前已挂载的 LightRAG 分片，例如：What mechanisms mediate phage resistance?",
              "Ask a research question across mounted LightRAG shards..."
            )}
            minLength={2}
            required
          />
          <button type="submit" disabled={submitting || query.trim().length < 2}>
            {submitting ? t("搜索中…", "Searching…") : t("搜索", "Search")}
          </button>
        </div>
        <div className="rag-controls">
          <label>
            {t("检索模式", "Mode")}
            <select value={mode} onChange={(e) => setMode(e.target.value as RagQueryMode)}>
              {MODES.map((m) => (
                <option key={m} value={m}>{m}</option>
              ))}
            </select>
          </label>
          <label>
            {t("单分片 Top-K", "Per-shard Top-K")}
            <input
              type="number"
              min={1}
              max={20}
              value={topK}
              onChange={(e) => setTopK(Math.max(1, Math.min(20, Number(e.target.value) || 5)))}
            />
          </label>
        </div>
      </form>

      {submitting && stageLabel && (
        <p className="version-warning" role="status">
          {stageLabel}
        </p>
      )}

      {error && (
        <div className="error-banner" role="alert">
          <span>{error}</span>
        </div>
      )}

      {result && (
        <div className="rag-result-grid">
          {result.partial && (
            <p className="version-warning" role="status">
              {t(
                `注意：仅 ${result.shards_ok}/${result.shards_total} 个分片返回结果，当前回答基于部分分片汇总。`,
                `Partial result: ${result.shards_ok}/${result.shards_total} shards responded.`
              )}
            </p>
          )}

          <article className="rag-answer-card">
            <div className="rag-answer-meta">
              <span>
                {t(
                  `模式: ${result.mode} · 命中分片 ${result.shards_ok}/${result.shards_total}${result.elapsed_seconds > 0 ? ` · 耗时 ${result.elapsed_seconds}s` : ""}${cachedHit ? " · 缓存命中" : ""}`,
                  `Mode: ${result.mode} · Shards ${result.shards_ok}/${result.shards_total}${result.elapsed_seconds > 0 ? ` · ${result.elapsed_seconds}s` : ""}${cachedHit ? " · cached" : ""}`
                )}
              </span>
              <div className="rag-shard-pills">
                {result.shards.map((s) => (
                  <span key={s.shard} className={`rag-shard-pill ${s.ok ? "ok" : "bad"}`}>
                    {s.shard}
                    {s.elapsed_seconds != null ? ` ${s.elapsed_seconds.toFixed(1)}s` : ""}
                  </span>
                ))}
              </div>
            </div>
            <div className="rag-answer-body">
              <MarkdownRenderer markdown={result.answer} />
            </div>
            {result.related_entities.length > 0 && (
              <div className="rag-link-actions">
                <button
                  type="button"
                  className="rag-link-btn"
                  onClick={() =>
                    onExploreSubgraph(
                      result.related_entities[0].name ||
                        result.related_entities[0].source_id
                    )
                  }
                >
                  {t(
                    `在知识图谱中探索核心命中实体：${result.related_entities[0].name || result.related_entities[0].source_id} →`,
                    `Explore top LightRAG entity in KG: ${result.related_entities[0].name || result.related_entities[0].source_id} →`
                  )}
                </button>
              </div>
            )}
          </article>

          {result.related_entities.length > 0 && (
            <section className="rag-entities-card">
              <h3>
                {t(
                  `LightRAG 检索命中的图谱实体 (${result.related_entities.length}，点击展开子图)`,
                  `LightRAG-retrieved KG entities (${result.related_entities.length}, click to explore subgraph)`
                )}
              </h3>
              <div className="rag-entity-chips">
                {result.related_entities.map((entity) => (
                  <button
                    key={entity.id}
                    type="button"
                    className="rag-entity-chip"
                    onClick={() => onExploreSubgraph(entity.name || entity.source_id)}
                  >
                    {entity.name || entity.source_id}
                    <small>d={formatNumber(entity.degree)}</small>
                  </button>
                ))}
              </div>
            </section>
          )}

          {result.references.length > 0 && (
            <section className="rag-refs-card">
              <h3>
                {t(`引用文献 (${result.references.length})`, `Cited references (${result.references.length})`)}
              </h3>
              <ol className="rag-ref-list">
                {result.references.map((ref, idx) => (
                  <li key={`${ref.reference_id}-${ref.file_path}-${idx}`}>
                    {ref.shard && <span className="rag-ref-shard">shard {ref.shard}</span>}
                    {onOpenDocument && ref.file_path ? (
                      <button
                        type="button"
                        className="rag-ref-btn"
                        onClick={() =>
                          onOpenDocument({
                            filePath: ref.file_path,
                            shardId: ref.shard
                          })
                        }
                      >
                        {ref.file_path}
                      </button>
                    ) : (
                      <span>{ref.file_path || ref.reference_id}</span>
                    )}
                  </li>
                ))}
              </ol>
            </section>
          )}
        </div>
      )}
    </section>
  );
}
