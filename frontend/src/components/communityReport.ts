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
  if (typeof error === "object" && error !== null && "status" in error) {
    const status = (error as { status?: unknown }).status;
    const detail =
      "detail" in error && typeof (error as { detail?: unknown }).detail === "string"
        ? (error as { detail: string }).detail
        : "message" in error && typeof (error as { message?: unknown }).message === "string"
          ? (error as { message: string }).message
          : null;
    if (status === 404 && detail !== null) {
      if (detail === "community reports are not configured") {
        return "unavailable";
      }
      if (detail.startsWith("report target is absent from the active hierarchy")) {
        return "missing_target";
      }
    }
    if (status === 503 && detail === "community report storage is not configured") {
      return "unavailable";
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
