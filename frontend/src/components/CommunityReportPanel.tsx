import { useLocale } from "../locale";
import type { CommunityEvidenceRef } from "../types";
import type { CommunityReportResult } from "./communityReport";
import { communityEvidenceHref } from "./communityReport";

interface Props {
  result: CommunityReportResult | null;
  onRetry: () => void;
}

function StaleNotice() {
  const { t } = useLocale();
  return (
    <p className="community-report-warning" role="status">
      {t(
        "此报告基于不同图谱版本，仅作为只读历史版本展示；证据标识不会链接到当前图谱。",
        "This report was built for a different graph revision and is shown read-only. Evidence identifiers are not linked to the current graph.",
      )}
    </p>
  );
}

function EvidenceLinks({
  evidence,
  readOnly,
}: {
  evidence: CommunityEvidenceRef[];
  readOnly: boolean;
}) {
  const { t } = useLocale();
  return (
    <ul className="community-report-evidence" aria-label={t("证据链接", "Evidence links")}>
      {evidence.map((reference) => {
        const href = communityEvidenceHref(reference, { readOnly });
        const label = reference.object_kind === "entity"
          ? t("实体证据", "Entity evidence")
          : t("关系证据", "Relation evidence");
        const accessibleLabel = reference.object_kind === "entity"
          ? t(
            `实体证据 ${reference.object_key}，文档 ${reference.document_id}，片段 ${reference.chunk_id}`,
            `Entity evidence for ${reference.object_key}, document ${reference.document_id}, chunk ${reference.chunk_id}`,
          )
          : t(
            `关系证据 ${reference.object_key}，文档 ${reference.document_id}，片段 ${reference.chunk_id}`,
            `Relation evidence for ${reference.object_key}, document ${reference.document_id}, chunk ${reference.chunk_id}`,
          );
        const content = (
          <>
            <span>{label}</span>
            <code>{reference.document_id} · {reference.chunk_id}</code>
          </>
        );
        return (
          <li key={`${reference.object_kind}:${reference.object_key}:${reference.chunk_id}`}>
            {href === null ? (
              <span className="community-report-evidence-static" aria-label={accessibleLabel}>
                {content}
              </span>
            ) : (
              <a
                href={href}
                target="_blank"
                rel="noreferrer"
                aria-label={accessibleLabel}
              >
                {content}
              </a>
            )}
          </li>
        );
      })}
    </ul>
  );
}

export function CommunityReportPanel({ result, onRetry }: Props) {
  const { t, formatNumber } = useLocale();
  if (result === null) return null;

  if (result.kind === "loading") {
    return (
      <section className="community-report" aria-busy="true" aria-labelledby="community-report-heading">
        <h2 id="community-report-heading">{t("社区报告", "Community report")}</h2>
        <p className="hierarchy-status" role="status">
          {t("正在加载社区报告…", "Loading community report…")}
        </p>
      </section>
    );
  }

  if (result.kind === "unavailable") {
    return (
      <section className="community-report community-report-state" aria-labelledby="community-report-heading">
        <h2 id="community-report-heading">{t("社区报告", "Community report")}</h2>
        <p role="status">{t("当前服务未配置可核查的社区报告。", "This service has no verified community reports configured.")}</p>
      </section>
    );
  }

  if (result.kind === "missing_target") {
    return (
      <section className="community-report community-report-state" aria-labelledby="community-report-heading">
        <h2 id="community-report-heading">{t("社区报告", "Community report")}</h2>
        <p role="status">
          {t(
            "当前层级中找不到该社区的报告目标，结构浏览仍可继续。",
            "The report target is absent from the active hierarchy. Structure browsing remains available.",
          )}
        </p>
      </section>
    );
  }

  if (result.kind === "error") {
    return (
      <section className="community-report community-report-state" aria-labelledby="community-report-heading">
        <h2 id="community-report-heading">{t("社区报告", "Community report")}</h2>
        <p role="status">{t("无法加载社区报告。", "Could not load the community report.")}</p>
        <button className="hierarchy-control" type="button" onClick={onRetry}>
          {t("重试", "Retry")}
        </button>
      </section>
    );
  }

  const { page } = result;
  const report = page.report;
  if (page.status === "missing" || !report) {
    return (
      <section className="community-report community-report-state" aria-labelledby="community-report-heading">
        <h2 id="community-report-heading">{t("社区报告", "Community report")}</h2>
        {page.stale_analysis && <StaleNotice />}
        <p role="status">
          {t("此社区尚未发布可核查摘要。", "No verifiable summary has been published for this community.")}
        </p>
      </section>
    );
  }

  if (report.status === "abstained" || report.abstain) {
    return (
      <section className="community-report community-report-state" aria-labelledby="community-report-heading">
        <header className="community-report-header">
          <div>
            <p className="community-report-kicker">{t("社区报告", "Community report")}</p>
            <h2 id="community-report-heading">{t("缺少可核查摘要", "No verifiable summary")}</h2>
          </div>
          <span className="community-report-badge">{t("已弃权", "Abstained")}</span>
        </header>
        {page.stale_analysis && <StaleNotice />}
        <p role="status">
          {t(
            "报告中的内容未能通过原文与证据校验，因此没有展示任何摘要主张。",
            "The report did not pass source and evidence validation, so no summary claims are shown.",
          )}
        </p>
      </section>
    );
  }

  return (
    <section
      className={`community-report${page.status === "stale" ? " community-report-stale" : ""}`}
      aria-labelledby="community-report-heading"
    >
      <header className="community-report-header">
        <div>
          <p className="community-report-kicker">{t("证据支持的社区主题", "Evidence-backed community topic")}</p>
          <h2 id="community-report-heading">{report.title}</h2>
        </div>
        <span className="community-report-badge">
          {page.status === "stale"
            ? t("只读历史报告", "Read-only historical report")
            : t("证据已验证", "Evidence verified")}
        </span>
      </header>
      {page.stale_analysis && <StaleNotice />}
      {report.rejected_claim_count > 0 && (
        <p className="community-report-filtered">
          {t(
            `已隐藏 ${formatNumber(report.rejected_claim_count)} 条未通过证据校验的主张。`,
            `${formatNumber(report.rejected_claim_count)} claim${report.rejected_claim_count === 1 ? "" : "s"} failed evidence validation and are not shown.`,
          )}
        </p>
      )}
      <dl className="community-report-versions">
        <div>
          <dt>{t("图谱版本", "Graph version")}</dt>
          <dd>{page.graph_version}</dd>
        </div>
        {page.status === "stale" && (
          <div>
            <dt>{t("报告图谱版本", "Report graph version")}</dt>
            <dd>{report.graph_version}</dd>
          </div>
        )}
        <div><dt>{t("层级版本", "Hierarchy version")}</dt><dd>{page.hierarchy_version}</dd></div>
        <div><dt>{t("摘要版本", "Summary version")}</dt><dd>{page.summary_version}</dd></div>
      </dl>
      <ol className="community-report-claims">
        {report.claims.map((claim) => (
          <li key={`${claim.text}:${claim.quoted_span}`}>
            <p>{claim.text}</p>
            <blockquote>
              <q>{claim.quoted_span}</q>
            </blockquote>
            <EvidenceLinks
              evidence={claim.evidence_refs}
              readOnly={page.status === "stale"}
            />
          </li>
        ))}
      </ol>
    </section>
  );
}
