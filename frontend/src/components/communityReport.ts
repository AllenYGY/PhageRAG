import type { CommunityEvidenceRef, CommunityReportPage } from "../types";

export type CommunityReportResult =
  | { kind: "loading" }
  | { kind: "loaded"; page: CommunityReportPage }
  | { kind: "unavailable" }
  | { kind: "missing_target" }
  | { kind: "error" };

export type CommunityReportFailureKind =
  | "unavailable"
  | "missing_target"
  | "error";

export function classifyCommunityReportFailure(
  error: unknown,
): CommunityReportFailureKind {
  if (
    typeof error === "object"
    && error !== null
    && "status" in error
    && "detail" in error
    && error.status === 404
    && typeof error.detail === "string"
  ) {
    if (error.detail === "community reports are not configured") {
      return "unavailable";
    }
    if (error.detail.startsWith("report target is absent from the active hierarchy")) {
      return "missing_target";
    }
  }
  return "error";
}

export function communityEvidenceHref(
  evidence: Pick<CommunityEvidenceRef, "object_kind" | "object_key">,
  { readOnly = false }: { readOnly?: boolean } = {},
): string | null {
  if (readOnly) return null;
  const collection = evidence.object_kind === "entity" ? "entities" : "relationships";
  return `/api/${collection}/${encodeURIComponent(evidence.object_key)}/evidence`;
}
