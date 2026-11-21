import { FormEvent, useEffect, useState } from "react";

import { useLocale } from "../locale";
import type {
  ComponentCursorSummary,
  EntityReviewPayload,
  EvidenceStatus,
  QualityConflict,
  QualityEntity,
  QualityEntityFilters,
  QualityReviewStatus
} from "../types";

interface LocalizedOption<T> {
  value: T;
  label: [zh: string, en: string];
}

export const EVIDENCE_STATUS_OPTIONS: LocalizedOption<EvidenceStatus>[] = [
  { value: "missing", label: ["缺失", "Missing"] },
  { value: "fallback", label: ["回退", "Fallback"] },
  { value: "unresolved", label: ["未解析", "Unresolved"] },
  { value: "resolved", label: ["已解析", "Resolved"] }
];

export const CONFLICT_OPTIONS: LocalizedOption<QualityConflict>[] = [
  { value: "name", label: ["名称", "Name"] },
  { value: "entity_type", label: ["类型", "Type"] },
  { value: "description", label: ["描述", "Description"] },
  { value: "shards", label: ["分片", "Shards"] },
  { value: "keywords", label: ["关键词", "Keywords"] }
];

export const REVIEW_STATUS_OPTIONS: LocalizedOption<QualityReviewStatus>[] = [
  { value: "unreviewed", label: ["未审", "Unreviewed"] },
  { value: "needs_review", label: ["待审", "Needs review"] },
  { value: "approved", label: ["通过", "Approved"] },
  { value: "quarantined", label: ["隔离", "Quarantined"] }
];

function optionLabel<T>(
  options: LocalizedOption<T>[],
  value: T,
  t: ReturnType<typeof useLocale>["t"]
): string {
  const label = options.find((item) => item.value === value)?.label;
  return label ? t(...label) : t("未知", "Unknown");
}

function toggleValue<T>(values: T[], value: T): T[] {
  return values.includes(value)
    ? values.filter((item) => item !== value)
    : [...values, value];
}

function shardValues(value: string): string[] {
  return Array.from(
    new Set(
      value
        .split(",")
        .map((item) => item.trim())
    )
  );
}

interface QualityFilterControlsProps {
  draft: QualityEntityFilters;
  loading: boolean;
  onChange: (filters: QualityEntityFilters) => void;
  onApply: () => void;
  onReset: () => void;
}

export function QualityFilterControls({
  draft,
  loading,
  onChange,
  onApply,
  onReset
}: QualityFilterControlsProps) {
  const { t, formatNumber } = useLocale();
  const activeFilterCount =
    draft.evidence_statuses.length +
    draft.conflicts.length +
    draft.review_statuses.length +
    draft.shards.length +
    (draft.conflict_only ? 1 : 0) +
    (draft.quarantined === null ? 0 : 1);
  return (
    <section className="quality-control-section" aria-label={t("质量审计筛选", "Quality audit filters")}>
      <div className="subsection-heading">
        <span>{t("质量筛选", "Quality filters")}</span>
        <small>
          {activeFilterCount
            ? t(
                `${formatNumber(activeFilterCount)} 项附加条件`,
                `${formatNumber(activeFilterCount)} ${activeFilterCount === 1 ? "additional filter" : "additional filters"}`
              )
            : t("低度优先", "Lowest degree first")}
        </small>
      </div>

      <label className="compact-field">
        <span>{t("名称或 Source ID", "Name or Source ID")}</span>
        <input
          type="search"
          value={draft.text}
          placeholder={t("筛选审计记录", "Filter audit records")}
          onChange={(event) => onChange({ ...draft, text: event.target.value })}
        />
      </label>

      <fieldset className="filter-fieldset">
        <legend>{t("度数", "Degree")}</legend>
        <div className="filter-chips">
          {[0, 1].map((degree) => (
            <button
              key={degree}
              type="button"
              className={draft.degrees.includes(degree) ? "is-active" : ""}
              aria-pressed={draft.degrees.includes(degree)}
              onClick={() =>
                onChange({
                  ...draft,
                  degrees: toggleValue(draft.degrees, degree)
                })
              }
            >
              {degree === 0 ? t("孤立", "Isolated") : t("低度", "Low degree")}{" "}
              {formatNumber(degree)}
            </button>
          ))}
        </div>
      </fieldset>

      <details className="filter-disclosure" open>
        <summary>{t("证据状态", "Evidence status")}</summary>
        <div className="filter-chips">
          {EVIDENCE_STATUS_OPTIONS.map((item) => (
            <button
              key={item.value}
              type="button"
              className={draft.evidence_statuses.includes(item.value) ? "is-active" : ""}
              aria-pressed={draft.evidence_statuses.includes(item.value)}
              onClick={() =>
                onChange({
                  ...draft,
                  evidence_statuses: toggleValue(
                    draft.evidence_statuses,
                    item.value
                  )
                })
              }
            >
              {t(...item.label)}
            </button>
          ))}
        </div>
        <p className="field-hint">{t("未选择时返回全部证据状态。", "Leave all options unselected to include every evidence status.")}</p>
      </details>

      <details className="filter-disclosure">
        <summary>{t("字段冲突", "Field conflicts")}</summary>
        <div className="filter-chips">
          {CONFLICT_OPTIONS.map((item) => (
            <button
              key={item.value}
              type="button"
              className={draft.conflicts.includes(item.value) ? "is-active" : ""}
              aria-pressed={draft.conflicts.includes(item.value)}
              onClick={() =>
                onChange({
                  ...draft,
                  conflicts: toggleValue(draft.conflicts, item.value)
                })
              }
            >
              {t(...item.label)}
            </button>
          ))}
        </div>
        <label className="check-field">
          <input
            type="checkbox"
            checked={draft.conflict_only}
            onChange={(event) =>
              onChange({ ...draft, conflict_only: event.target.checked })
            }
          />
          <span>{t("仅显示存在冲突的实体", "Show only entities with conflicts")}</span>
        </label>
      </details>

      <details className="filter-disclosure">
        <summary>{t("审核与隔离", "Review and quarantine")}</summary>
        <div className="filter-chips">
          {REVIEW_STATUS_OPTIONS.map((item) => (
            <button
              key={item.value}
              type="button"
              className={draft.review_statuses.includes(item.value) ? "is-active" : ""}
              aria-pressed={draft.review_statuses.includes(item.value)}
              onClick={() =>
                onChange({
                  ...draft,
                  review_statuses: toggleValue(
                    draft.review_statuses,
                    item.value
                  )
                })
              }
            >
              {t(...item.label)}
            </button>
          ))}
        </div>
        <label className="compact-field">
          <span>{t("隔离状态", "Quarantine status")}</span>
          <select
            value={draft.quarantined === null ? "any" : String(draft.quarantined)}
            onChange={(event) =>
              onChange({
                ...draft,
                quarantined:
                  event.target.value === "any"
                    ? null
                    : event.target.value === "true"
              })
            }
          >
            <option value="any">{t("全部", "All")}</option>
            <option value="true">{t("仅隔离", "Quarantined only")}</option>
            <option value="false">{t("未隔离", "Not quarantined")}</option>
          </select>
        </label>
      </details>

      <label className="compact-field">
        <span>{t("来源分片", "Source shards")}</span>
        <input
          value={draft.shards.join(",")}
          placeholder={t("例如 02,06", "e.g. 02,06")}
          onChange={(event) =>
            onChange({ ...draft, shards: shardValues(event.target.value) })
          }
        />
      </label>

      <div className="filter-actions">
        <button type="button" className="primary-action" onClick={onApply} disabled={loading}>
          {t("应用筛选", "Apply filters")}
        </button>
        <button type="button" onClick={onReset} disabled={loading}>
          {t("重置", "Reset")}
        </button>
      </div>
    </section>
  );
}

interface ComponentFilterDraft {
  min_nodes: number;
  max_nodes: number | null;
  shards: string[];
}

interface ComponentFilterControlsProps {
  draft: ComponentFilterDraft;
  loading: boolean;
  onChange: (filters: ComponentFilterDraft) => void;
  onApply: () => void;
  onReset: () => void;
}

export function ComponentFilterControls({
  draft,
  loading,
  onChange,
  onApply,
  onReset
}: ComponentFilterControlsProps) {
  const { t } = useLocale();
  return (
    <section className="quality-control-section" aria-label={t("连通分量筛选", "Connected component filters")}>
      <div className="subsection-heading">
        <span>{t("分量索引", "Component index")}</span>
        <small>{t("按节点数降序", "Largest components first")}</small>
      </div>
      <div className="split-fields">
        <label className="compact-field">
          <span>{t("最少节点", "Minimum nodes")}</span>
          <input
            type="number"
            min={1}
            value={draft.min_nodes}
            onChange={(event) =>
              onChange({
                ...draft,
                min_nodes: Math.max(1, Number(event.target.value) || 1)
              })
            }
          />
        </label>
        <label className="compact-field">
          <span>{t("最多节点", "Maximum nodes")}</span>
          <input
            type="number"
            min={1}
            value={draft.max_nodes ?? ""}
            placeholder={t("不限", "No limit")}
            onChange={(event) =>
              onChange({
                ...draft,
                max_nodes: event.target.value
                  ? Math.max(1, Number(event.target.value))
                  : null
              })
            }
          />
        </label>
      </div>
      <label className="compact-field">
        <span>{t("来源分片", "Source shards")}</span>
        <input
          value={draft.shards.join(",")}
          placeholder={t("例如 02,06", "e.g. 02,06")}
          onChange={(event) =>
            onChange({ ...draft, shards: shardValues(event.target.value) })
          }
        />
      </label>
      <p className="field-hint">
        {t(
          "小型岛可设为 1–1，再用稳定游标逐页查看，无需加载全图。",
          "Set both limits to 1 to browse isolated nodes page by page without loading the full graph."
        )}
      </p>
      <div className="filter-actions">
        <button type="button" className="primary-action" onClick={onApply} disabled={loading}>
          {t("应用筛选", "Apply filters")}
        </button>
        <button type="button" onClick={onReset} disabled={loading}>
          {t("重置", "Reset")}
        </button>
      </div>
    </section>
  );
}

interface QualityEntityListProps {
  items: QualityEntity[];
  selectedId?: string | null;
  onSelect: (entity: QualityEntity) => void;
}

export function QualityEntityList({
  items,
  selectedId,
  onSelect
}: QualityEntityListProps) {
  const { t, formatNumber } = useLocale();
  if (items.length === 0) {
    return (
      <p className="reserve-empty">
        {t("当前筛选没有审计实体。", "No audited entities match these filters.")}
      </p>
    );
  }
  return (
    <div className="cursor-item-list">
      {items.map((entity) => (
        <button
          type="button"
          key={entity.id}
          className={`cursor-item quality-entity-item ${
            selectedId === entity.id ? "is-selected" : ""
          }`}
          onClick={() => onSelect(entity)}
          aria-pressed={selectedId === entity.id}
        >
          <span className="cursor-item-title">{entity.name || entity.source_id}</span>
          <span className="cursor-item-subtitle">
            {entity.entity_type || t("未分类", "Uncategorized")} · {t("度数", "Degree")}{" "}
            {formatNumber(entity.degree)}
          </span>
          <span className="quality-badges">
            <em className={`evidence-status ${entity.evidence_status}`}>
              {optionLabel(EVIDENCE_STATUS_OPTIONS, entity.evidence_status, t)}
            </em>
            <em className={`review-status ${entity.review_status}`}>
              {optionLabel(REVIEW_STATUS_OPTIONS, entity.review_status, t)}
            </em>
            {entity.conflicts.length > 0 && (
              <em className="conflict-status">
                {formatNumber(entity.conflicts.length)} {t("冲突", entity.conflicts.length === 1 ? "conflict" : "conflicts")}
              </em>
            )}
          </span>
        </button>
      ))}
    </div>
  );
}

interface ComponentCursorListProps {
  items: ComponentCursorSummary[];
  selectedId?: number | null;
  onSelect: (component: ComponentCursorSummary) => void;
}

export function ComponentCursorList({
  items,
  selectedId,
  onSelect
}: ComponentCursorListProps) {
  const { t, formatNumber } = useLocale();
  if (items.length === 0) {
    return (
      <p className="reserve-empty">
        {t("当前筛选没有连通分量。", "No connected components match these filters.")}
      </p>
    );
  }
  return (
    <div className="cursor-item-list">
      {items.map((component) => (
        <button
          type="button"
          key={component.component_id}
          className={`cursor-item ${
            selectedId === component.component_id ? "is-selected" : ""
          }`}
          onClick={() => onSelect(component)}
          aria-pressed={selectedId === component.component_id}
        >
          <span className="cursor-item-title">
            {t("分量", "Component")} {component.component_id}
            {component.is_largest && <em className="largest-badge">{t("最大", "Largest")}</em>}
          </span>
          <span className="cursor-item-subtitle">
            {formatNumber(component.nodes)} {t("节点", component.nodes === 1 ? "node" : "nodes")} ·{" "}
            {t("孤立", "Isolated")} {formatNumber(component.isolated_nodes)} ·{" "}
            {t("叶节点", "Leaf nodes")} {formatNumber(component.degree_one_nodes)}
          </span>
          <span className="cursor-item-subtitle">
            {t("度数", "Degree")} {formatNumber(component.min_degree)}–{formatNumber(component.max_degree)}
          </span>
        </button>
      ))}
    </div>
  );
}

interface QualityEntityDetailsProps {
  entity: QualityEntity;
}

export function QualityEntityDetails({ entity }: QualityEntityDetailsProps) {
  const { t, formatNumber } = useLocale();
  return (
    <section className="quality-detail-card">
      <div className="quality-detail-heading">
        <span>{t("审计状态", "Audit status")}</span>
        <div className="quality-badges">
          <em className={`evidence-status ${entity.evidence_status}`}>
            {t("证据", "Evidence")} {optionLabel(EVIDENCE_STATUS_OPTIONS, entity.evidence_status, t)}
          </em>
          <em className={`review-status ${entity.review_status}`}>
            {optionLabel(REVIEW_STATUS_OPTIONS, entity.review_status, t)}
          </em>
          {entity.quarantined && <em className="conflict-status">{t("已隔离", "Quarantined")}</em>}
        </div>
      </div>
      <div className="entity-facts">
        <div>
          <span>{t("分量", "Component")}</span>
          <strong>{entity.component_id ?? "—"}</strong>
        </div>
        <div>
          <span>{t("核心数", "Core number")}</span>
          <strong>{entity.core_number == null ? "—" : formatNumber(entity.core_number)}</strong>
        </div>
        <div>
          <span>{t("冲突", "Conflicts")}</span>
          <strong>
            {entity.conflicts.map((conflict) => optionLabel(CONFLICT_OPTIONS, conflict, t)).join(" · ") || t("无", "None")}
          </strong>
        </div>
        <div>
          <span>{t("证据数", "Evidence count")}</span>
          <strong>{formatNumber(entity.evidence_count)}</strong>
        </div>
      </div>
      {(entity.review_reason || entity.quarantine_reason) && (
        <p className="review-note-readback">
          {entity.review_reason || entity.quarantine_reason}
        </p>
      )}
      {(entity.reviewed_by || entity.reviewed_at) && (
        <p className="review-audit-meta">
          {entity.reviewed_by || t("未记录操作者", "Reviewer not recorded")} ·{" "}
          {entity.reviewed_at || t("未记录时间", "Time not recorded")}
        </p>
      )}
    </section>
  );
}

interface EntityReviewFormProps {
  entity: QualityEntity;
  submitting: boolean;
  onSubmit: (payload: EntityReviewPayload, adminToken: string) => Promise<void>;
}

export function EntityReviewForm({
  entity,
  submitting,
  onSubmit
}: EntityReviewFormProps) {
  const { t } = useLocale();
  const [reviewStatus, setReviewStatus] = useState<QualityReviewStatus>(
    entity.review_status
  );
  const [quarantined, setQuarantined] = useState(entity.quarantined);
  const [note, setNote] = useState("");
  const [adminToken, setAdminToken] = useState("");

  useEffect(() => {
    setReviewStatus(entity.review_status);
    setQuarantined(entity.quarantined);
    setNote("");
  }, [entity.id, entity.review_status, entity.quarantined]);

  const effectiveQuarantined =
    reviewStatus === "quarantined" ? true : quarantined;
  const submit = async (event: FormEvent) => {
    event.preventDefault();
    await onSubmit(
      {
        review_status: reviewStatus,
        quarantined: effectiveQuarantined,
        note: note.trim()
      },
      adminToken.trim()
    );
  };

  return (
    <form className="review-form" onSubmit={(event) => void submit(event)}>
      <div className="subsection-heading">
        <span>{t("审核操作", "Review actions")}</span>
        <small>
          {t("管理员令牌仅保留在当前页面内存", "The admin token is kept in memory on this page only.")}
        </small>
      </div>
      <label className="compact-field">
        <span>{t("管理员令牌", "Admin token")}</span>
        <input
          type="password"
          value={adminToken}
          autoComplete="off"
          spellCheck={false}
          placeholder={t("Bearer 令牌", "Bearer token")}
          onChange={(event) => setAdminToken(event.target.value)}
        />
      </label>
      <div className="split-fields">
        <label className="compact-field">
          <span>{t("审核状态", "Review status")}</span>
          <select
            value={reviewStatus}
            onChange={(event) => {
              const next = event.target.value as QualityReviewStatus;
              setReviewStatus(next);
              if (next === "quarantined") {
                setQuarantined(true);
              }
            }}
          >
            {REVIEW_STATUS_OPTIONS.map((item) => (
              <option key={item.value} value={item.value}>
                {t(...item.label)}
              </option>
            ))}
          </select>
        </label>
        <label className="check-field review-quarantine">
          <input
            type="checkbox"
            checked={effectiveQuarantined}
            disabled={reviewStatus === "quarantined"}
            onChange={(event) => setQuarantined(event.target.checked)}
          />
          <span>{t("隔离实体", "Quarantine entity")}</span>
        </label>
      </div>
      <label className="compact-field">
        <span>{t("理由 / 备注", "Reason / notes")}</span>
        <textarea
          rows={4}
          value={note}
          placeholder={t(
            "记录证据判断、冲突处理或隔离理由",
            "Record your evidence assessment, conflict resolution, or reason for quarantine."
          )}
          onChange={(event) => setNote(event.target.value)}
        />
      </label>
      <button
        type="submit"
        className="primary-action review-submit"
        disabled={submitting || !adminToken.trim() || !note.trim()}
      >
        {submitting ? t("正在提交审核", "Submitting review") : t("提交审核", "Submit review")}
      </button>
    </form>
  );
}
