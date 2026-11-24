import { useEffect, useMemo, useRef, useState } from "react";

import { api, HttpError } from "../api";
import { useLocale } from "../locale";
import type { Message } from "../locale";
import type { GraphEdge, GraphNode, HierarchyItem, HierarchyPage } from "../types";
import { CommunityReportPanel } from "./CommunityReportPanel";
import type { CommunityReportResult } from "./communityReport";
import { classifyCommunityReportFailure } from "./communityReport";
import { GraphCanvas } from "./GraphCanvas";
import "./hierarchy.css";

const KIND_LABELS: Record<HierarchyItem["kind"], Message> = {
  component: ["分量", "Component"],
  community: ["社区", "Community"],
  entity: ["实体", "Entity"]
};

interface Location {
  breadcrumb: HierarchyItem[];
  cursors: (string | null)[];
}

type Result =
  | { kind: "loaded"; page: HierarchyPage }
  | { kind: "unavailable" | "error" }
  | { kind: "busy"; retryAfterSeconds: number };

interface Props {
  selectedEntityId?: string;
  entityLoading: boolean;
  onOpenEntity: (id: string, graphVersion: string) => void;
}

function aggregateGraph(page: HierarchyPage | undefined) {
  const aggregates = page?.items.filter((item) => item.kind !== "entity") ?? [];
  const byId = new Map(aggregates.map((item) => [item.id, item]));
  const edges: GraphEdge[] = [];
  for (const edge of page?.edges ?? []) {
    if (edge.source_id === edge.target_id || edge.edge_count <= 0 ||
        !byId.has(edge.source_id) || !byId.has(edge.target_id)) continue;
    edges.push({
      id: JSON.stringify([edge.source_id, edge.target_id]),
      source: edge.source_id,
      target: edge.target_id,
      weight: edge.edge_count
    });
  }
  const nodes: GraphNode[] = aggregates.map((item) => ({
    id: item.id,
    label: item.name || item.id,
    kind: "community",
    nodes: item.member_count
  }));
  return { nodes, edges, byId };
}

function ignoreGraphEvent() {}

export function HierarchyBrowser({ selectedEntityId, entityLoading, onOpenEntity }: Props) {
  const { t, message, formatNumber } = useLocale();
  const [location, setLocation] = useState<Location>({ breadcrumb: [], cursors: [null] });
  const [result, setResult] = useState<Result | null>(null);
  const [loadAttempt, setLoadAttempt] = useState(0);
  const [reportResult, setReportResult] = useState<CommunityReportResult | null>(null);
  const [reportAttempt, setReportAttempt] = useState(0);
  const pathNav = useRef<HTMLElement>(null);
  const parentId = location.breadcrumb.at(-1)?.id ?? null;
  const activeItem = location.breadcrumb.at(-1);
  const communityTargetId = activeItem?.kind === "community" ? activeItem.id : null;

  useEffect(() => {
    const parent = location.breadcrumb.at(-1)?.id ?? null;
    const cursor = location.cursors.at(-1) ?? null;
    const controller = new AbortController();
    let retryTimer: number | undefined;
    void api.hierarchy(parent, cursor, controller.signal).then(
      (page) => {
        if (!controller.signal.aborted) setResult({ kind: "loaded", page });
      },
      (error: unknown) => {
        if (controller.signal.aborted) return;
        if (error instanceof HttpError && error.status === 503) {
          const retryAfterSeconds = error.retryAfterSeconds ?? 5;
          setResult({ kind: "busy", retryAfterSeconds });
          retryTimer = window.setTimeout(() => {
            if (!controller.signal.aborted) {
              setLoadAttempt((attempt) => attempt + 1);
            }
          }, retryAfterSeconds * 1000);
          return;
        }
        setResult({ kind: error instanceof HttpError && error.status === 404 ? "unavailable" : "error" });
      }
    );
    return () => {
      controller.abort();
      if (retryTimer !== undefined) window.clearTimeout(retryTimer);
    };
  }, [loadAttempt, location]);

  useEffect(() => {
    if (communityTargetId === null) {
      setReportResult(null);
      return;
    }
    const controller = new AbortController();
    setReportResult({ kind: "loading" });
    void api.communityReport(communityTargetId, controller.signal).then(
      (page) => {
        if (!controller.signal.aborted) setReportResult({ kind: "loaded", page });
      },
      (error: unknown) => {
        if (controller.signal.aborted) return;
        setReportResult({ kind: classifyCommunityReportFailure(error) });
      }
    );
    return () => controller.abort();
  }, [communityTargetId, reportAttempt]);

  const page = result?.kind === "loaded" ? result.page : undefined;
  const graph = useMemo(() => aggregateGraph(page), [page]);
  const breadcrumb = page?.breadcrumb ?? location.breadcrumb;
  const rootLabel = t("全部分量", "All components");
  const itemName = (item: HierarchyItem) => item.name || (
    item.kind === "entity" ? item.id : `${message(KIND_LABELS[item.kind])} ${item.id.replace(/^(component|community):/, "")}`
  );

  const navigate = (next: Location) => {
    pathNav.current?.focus();
    setResult(null);
    setReportResult(null);
    setLocation(next);
  };
  const previousPage = () => navigate({
    breadcrumb,
    cursors: location.cursors.slice(0, -1)
  });

  const openItem = (item: HierarchyItem) => {
    if (item.kind === "entity") {
      if (page) onOpenEntity(item.id, page.graph_version);
    } else {
      navigate({ breadcrumb: [...breadcrumb, item], cursors: [null] });
    }
  };

  return (
    <section className="hierarchy-browser">
      <nav className="hierarchy-path" ref={pathNav} tabIndex={-1} aria-label={t("层级路径", "Hierarchy path")}>
        <ol role="list">
          <li>
            {breadcrumb.length === 0 ? (
              <span aria-current="page">{rootLabel}</span>
            ) : (
              <button type="button" onClick={() => navigate({ breadcrumb: [], cursors: [null] })}>{rootLabel}</button>
            )}
          </li>
          {breadcrumb.map((item, index) => (
            <li key={item.id}>
              {index === breadcrumb.length - 1 ? (
                <span aria-current="page">{itemName(item)}</span>
              ) : (
                <button type="button" onClick={() => navigate({
                  breadcrumb: breadcrumb.slice(0, index + 1),
                  cursors: [null]
                })}>{itemName(item)}</button>
              )}
            </li>
          ))}
        </ol>
      </nav>

      {result === null && <p className="hierarchy-status" role="status">{t("正在加载层级…", "Loading hierarchy…")}</p>}
      {result?.kind === "busy" && (
        <div className="hierarchy-status" role="status">
          <p>{t(
            `服务正在准备层级数据，将在 ${result.retryAfterSeconds} 秒后重试。`,
            `Preparing hierarchy data. Retrying in ${result.retryAfterSeconds} seconds.`
          )}</p>
          <button className="hierarchy-control" type="button"
            onClick={() => setLoadAttempt((attempt) => attempt + 1)}>
            {t("立即重试", "Retry now")}
          </button>
        </div>
      )}
      {result && result.kind !== "loaded" && result.kind !== "busy" && (
        <div className={result.kind === "error" ? "error-banner" : "hierarchy-status"} role="status">
          <p>{result.kind === "unavailable"
            ? parentId === null
              ? t("当前服务未配置层级数据。", "Hierarchy data is not configured for this service.")
              : t("当前层级中已找不到此分组。", "This group is no longer available in the hierarchy.")
            : t("无法加载层级数据。", "Could not load hierarchy data.")}</p>
          <button className="hierarchy-control" type="button" onClick={() => navigate({ ...location, breadcrumb })}>
            {t("重试", "Retry")}
          </button>
          {location.cursors.length > 1 && (
            <button className="hierarchy-control" type="button" onClick={previousPage}>
              {t("上一页", "Previous")}
            </button>
          )}
        </div>
      )}
      {page?.stale_analysis && (
        <p className="version-warning" role="status">
          {t("此层级基于较早的图谱版本。", "This hierarchy was built from an earlier graph version.")}
        </p>
      )}
      {page && (
        <dl className="hierarchy-versions">
          <div><dt>{t("层级版本", "Hierarchy version")}</dt><dd>{page.hierarchy_version}</dd></div>
          <div><dt>{t("图谱版本", "Graph version")}</dt><dd>{page.graph_version}</dd></div>
        </dl>
      )}
      {communityTargetId !== null && (
        <CommunityReportPanel
          result={reportResult}
          onRetry={() => setReportAttempt((attempt) => attempt + 1)}
        />
      )}
      {graph.edges.length > 0 && (
        <section className="hierarchy-map" aria-labelledby="hierarchy-map-heading">
          <h2 className="hierarchy-list-heading" id="hierarchy-map-heading">
            {t("本页分组间的连线", "Connections between groups on this page")}
          </h2>
          <div className="canvas-frame">
            <GraphCanvas
              nodes={graph.nodes}
              edges={graph.edges}
              onNodeClick={(node) => {
                const item = graph.byId.get(node.id);
                if (item) openItem(item);
              }}
              onEdgeClick={ignoreGraphEvent}
              onStageClick={ignoreGraphEvent}
            />
          </div>
        </section>
      )}

      {page && (
        <>
          <h2 className="hierarchy-list-heading">
            {parentId === null ? t("分量", "Components") : t("下一级", "Children")}
          </h2>
          {page.items.length > 0 ? (
            <ul className="hierarchy-list" role="list">
              {page.items.map((item) => (
                <li key={item.id}>
                  <button type="button" onClick={() => openItem(item)}
                    disabled={item.kind === "entity" && entityLoading}
                    aria-pressed={item.kind === "entity" ? selectedEntityId === item.id : undefined}>
                    <span>
                      <strong>{itemName(item)}</strong>
                      <small>{item.kind === "entity"
                        ? (item.entity_type || message(KIND_LABELS.entity))
                        : t(`${formatNumber(item.member_count)} 个实体`, `${formatNumber(item.member_count)} ${item.member_count === 1 ? "entity" : "entities"}`)}</small>
                    </span>
                    <span className="hierarchy-chevron" aria-hidden="true" />
                  </button>
                </li>
              ))}
            </ul>
          ) : (
            <p className="hierarchy-status" role="status">{t("此层级暂无条目。", "There are no entries at this level.")}</p>
          )}
          <div className="hierarchy-pagination">
            <span role="status">
              {t(`第 ${formatNumber(location.cursors.length)} 页 · 共 ${formatNumber(page.total)} 项`,
                `Page ${formatNumber(location.cursors.length)} · ${formatNumber(page.total)} ${page.total === 1 ? "entry" : "entries"}`)}
            </span>
            <button type="button" className="hierarchy-control" disabled={location.cursors.length < 2}
              onClick={previousPage}>
              {t("上一页", "Previous")}
            </button>
            <button type="button" className="hierarchy-control" disabled={page.next_cursor === null}
              onClick={() => navigate({ breadcrumb, cursors: [...location.cursors, page.next_cursor] })}>
              {t("下一页", "Next")}
            </button>
          </div>
        </>
      )}
    </section>
  );
}
