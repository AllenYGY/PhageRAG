import { useMemo, useState } from "react";

import { useLocale } from "../locale";
import type { TopologyOverview } from "../types";
import "./topology.css";

interface Props {
  topology: TopologyOverview;
}

type ChartMode = "buckets" | "loglog";

export function TopologyOverviewPanel({ topology }: Props) {
  const { t, formatNumber } = useLocale();
  const [chartMode, setChartMode] = useState<ChartMode>("buckets");
  const [hoveredLabel, setHoveredLabel] = useState<string | null>(null);

  const maxBucketCount = useMemo(
    () => Math.max(1, ...topology.degree_buckets.map((bucket) => bucket.node_count)),
    [topology.degree_buckets]
  );

  const logScale = useMemo(() => {
    const points = topology.degree_log_points.filter((p) => p.degree > 0 && p.node_count > 0);
    if (points.length === 0) {
      return { points: [], maxLogX: 1, maxLogY: 1 };
    }
    const maxLogX = Math.max(1, ...points.map((p) => Math.log10(p.degree)));
    const maxLogY = Math.max(1, ...points.map((p) => Math.log10(p.node_count)));
    return { points, maxLogX, maxLogY };
  }, [topology.degree_log_points]);

  const width = 680;
  const height = 210;
  const padLeft = 48;
  const padRight = 16;
  const padTop = 18;
  const padBottom = 34;
  const plotW = width - padLeft - padRight;
  const plotH = height - padTop - padBottom;

  return (
    <section className="topology-panel" aria-label={t("知识图谱拓扑概览", "Graph topology overview")}>
      <div className="topology-header">
        <div>
          <h2>{t("图谱拓扑与节点度分布", "Graph topology & degree distribution")}</h2>
          <p>
            {t(
              `版本 ${topology.graph_version} · 分析 ${topology.analysis_version}`,
              `Graph ${topology.graph_version} · Analysis ${topology.analysis_version}`
            )}
          </p>
        </div>
        <div className="topology-mode-toggle" role="group" aria-label={t("度分布视图切换", "Degree chart mode")}>
          <button
            type="button"
            aria-pressed={chartMode === "buckets"}
            onClick={() => setChartMode("buckets")}
          >
            {t("分桶柱状图", "Degree buckets")}
          </button>
          <button
            type="button"
            aria-pressed={chartMode === "loglog"}
            onClick={() => setChartMode("loglog")}
          >
            {t("Log-Log 幂律", "Log-Log")}
          </button>
        </div>
      </div>

      <dl className="topology-kpi-grid">
        <div className="topology-kpi">
          <dt>{t("节点总数", "Total nodes")}</dt>
          <dd>{formatNumber(topology.nodes)}</dd>
          <small>
            {t(`孤立 ${formatNumber(topology.isolated_nodes)}`, `Isolated ${formatNumber(topology.isolated_nodes)}`)}
          </small>
        </div>
        <div className="topology-kpi">
          <dt>{t("关系总数", "Total edges")}</dt>
          <dd>{formatNumber(topology.edges)}</dd>
          <small>
            {t(`平均度 ${topology.avg_degree.toFixed(2)}`, `Avg degree ${topology.avg_degree.toFixed(2)}`)}
          </small>
        </div>
        <div className="topology-kpi">
          <dt>{t("度分布分位", "Degree quantiles")}</dt>
          <dd>
            {topology.median_degree} / {topology.p95_degree} / {formatNumber(topology.max_degree)}
          </dd>
          <small>{t("中位 / P95 / 最大度", "Median / P95 / Max")}</small>
        </div>
        <div className="topology-kpi">
          <dt>{t("连通分量", "Components")}</dt>
          <dd>{formatNumber(topology.component_count)}</dd>
          <small>
            {t(
              `最大分量 ${(topology.largest_component_ratio * 100).toFixed(1)}%`,
              `Largest ${(topology.largest_component_ratio * 100).toFixed(1)}%`
            )}
          </small>
        </div>
        <div className="topology-kpi">
          <dt>{t("社区 / Max K-Core", "Communities / K-Core")}</dt>
          <dd>
            {formatNumber(topology.community_count)} / {topology.max_core_number}
          </dd>
          <small>{t(`${topology.shard_count} 个活跃分片`, `${topology.shard_count} shards`)}</small>
        </div>
      </dl>

      <div className="topology-chart-card">
        {chartMode === "buckets" ? (
          <svg
            className="topology-chart-svg"
            viewBox={`0 0 ${width} ${height}`}
            role="img"
            aria-label={t("节点度分布柱状图", "Node degree distribution histogram")}
          >
            {[0, 0.25, 0.5, 0.75, 1].map((tick) => {
              const y = padTop + plotH * (1 - tick);
              const val = Math.round(maxBucketCount * tick);
              return (
                <g key={tick}>
                  <line x1={padLeft} y1={y} x2={width - padRight} y2={y} stroke="#d9ddd9" strokeDasharray="3 3" />
                  <text x={padLeft - 6} y={y + 4} textAnchor="end" fontSize="10" fill="#596478">
                    {val >= 1000 ? `${(val / 1000).toFixed(0)}k` : String(val)}
                  </text>
                </g>
              );
            })}
            {topology.degree_buckets.map((bucket, idx) => {
              const count = topology.degree_buckets.length || 1;
              const slotW = plotW / count;
              const barW = Math.max(10, slotW * 0.68);
              const x = padLeft + idx * slotW + (slotW - barW) / 2;
              const barH = Math.max(bucket.node_count > 0 ? 2 : 0, (bucket.node_count / maxBucketCount) * plotH);
              const y = padTop + plotH - barH;
              const isHovered = hoveredLabel === bucket.label;
              return (
                <g
                  key={bucket.label}
                  onMouseEnter={() =>
                    setHoveredLabel(
                      `${bucket.label}: ${formatNumber(bucket.node_count)} (${(bucket.ratio * 100).toFixed(2)}%)`
                    )
                  }
                  onMouseLeave={() => setHoveredLabel(null)}
                >
                  <rect
                    x={x}
                    y={y}
                    width={barW}
                    height={barH}
                    rx={3}
                    fill={isHovered ? "#202943" : "#344da9"}
                  >
                    <title>
                      {`${t("度区间", "Degree")} ${bucket.label}: ${formatNumber(bucket.node_count)} (${(bucket.ratio * 100).toFixed(2)}%)`}
                    </title>
                  </rect>
                  <text
                    x={x + barW / 2}
                    y={height - 12}
                    textAnchor="middle"
                    fontSize="10"
                    fill="#596478"
                  >
                    {bucket.label}
                  </text>
                </g>
              );
            })}
          </svg>
        ) : (
          <svg
            className="topology-chart-svg"
            viewBox={`0 0 ${width} ${height}`}
            role="img"
            aria-label={t("节点度分布双对数散点图", "Node degree log-log plot")}
          >
            <line x1={padLeft} y1={padTop} x2={padLeft} y2={padTop + plotH} stroke="#596478" />
            <line x1={padLeft} y1={padTop + plotH} x2={width - padRight} y2={padTop + plotH} stroke="#596478" />
            {logScale.points.map((pt) => {
              const cx = padLeft + (Math.log10(pt.degree) / logScale.maxLogX) * plotW;
              const cy = padTop + plotH - (Math.log10(pt.node_count) / logScale.maxLogY) * plotH;
              return (
                <circle
                  key={`${pt.degree}-${pt.node_count}`}
                  cx={cx}
                  cy={cy}
                  r={3.5}
                  fill="#344da9"
                  opacity={0.85}
                  onMouseEnter={() =>
                    setHoveredLabel(`d=${formatNumber(pt.degree)} → ${formatNumber(pt.node_count)}`)
                  }
                  onMouseLeave={() => setHoveredLabel(null)}
                >
                  <title>{`degree=${pt.degree}, nodes=${pt.node_count}`}</title>
                </circle>
              );
            })}
            <text x={padLeft + plotW / 2} y={height - 8} textAnchor="middle" fontSize="10" fill="#596478">
              {t("log10(节点度)", "log10(degree)")}
            </text>
            <text x={14} y={padTop + plotH / 2} textAnchor="middle" fontSize="10" fill="#596478" transform={`rotate(-90 14 ${padTop + plotH / 2})`}>
              {t("log10(节点数)", "log10(nodes)")}
            </text>
          </svg>
        )}
        <div className="topology-bars-caption">
          <span>
            {hoveredLabel ??
              t("悬停柱体或数据点查看精确节点数量与占比", "Hover bars or points for exact degree counts")}
          </span>
          <span>
            {t(
              `叶节点(d=1): ${formatNumber(topology.degree_one_nodes)} · 密度: ${topology.density.toExponential(2)}`,
              `Leaves(d=1): ${formatNumber(topology.degree_one_nodes)} · Density: ${topology.density.toExponential(2)}`
            )}
          </span>
        </div>
      </div>

      {topology.shard_stats.length > 0 && (
        <details className="topology-shards">
          <summary>
            {t(`各分片拓扑规模 (${topology.shard_stats.length} 个分片)`, `Per-shard breakdown (${topology.shard_stats.length} shards)`)}
          </summary>
          <div className="topology-shard-list">
            {topology.shard_stats.map((shard) => (
              <div className="topology-shard-item" key={shard.shard_id}>
                <strong>{t(`分片 ${shard.shard_id}`, `Shard ${shard.shard_id}`)}</strong>
                <span>
                  {formatNumber(shard.nodes)} {t("实体", "nodes")} · {formatNumber(shard.edges)} {t("关系", "edges")}
                </span>
              </div>
            ))}
          </div>
        </details>
      )}
    </section>
  );
}
