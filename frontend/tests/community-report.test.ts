import assert from "node:assert/strict";
import test from "node:test";

import {
  classifyCommunityReportFailure,
  communityEvidenceHref,
} from "../src/components/communityReport.ts";

test("community evidence links route every supported object kind through its API", () => {
  assert.equal(
    communityEvidenceHref({ object_kind: "entity", object_key: "entity/a b" }),
    "/api/entities/entity%2Fa%20b/evidence",
  );
  assert.equal(
    communityEvidenceHref({ object_kind: "relation", object_key: "edge/a b" }),
    "/api/relationships/edge%2Fa%20b/evidence",
  );
});

test("stale report evidence cannot navigate into the current graph", () => {
  assert.equal(
    communityEvidenceHref(
      { object_kind: "entity", object_key: "entity-alpha" },
      { readOnly: true },
    ),
    null,
  );
});

test("community report 404s distinguish unavailable storage from a missing target", () => {
  assert.equal(
    classifyCommunityReportFailure({
      status: 404,
      detail: "community reports are not configured",
    }),
    "unavailable",
  );
  assert.equal(
    classifyCommunityReportFailure({
      status: 404,
      detail: "report target is absent from the active hierarchy",
    }),
    "missing_target",
  );
  assert.equal(
    classifyCommunityReportFailure({
      status: 503,
      detail: "community report bundle failed validation",
    }),
    "error",
  );
  assert.equal(
    classifyCommunityReportFailure(
      Object.assign(new Error("community reports are not configured"), { status: 404 }),
    ),
    "unavailable",
  );
});
