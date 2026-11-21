# Pilot 06 live HTTP acceptance

The published pilot passed the live HTTP checks on 2026-11-20. The final image
returned the expected Degree 0 and 1 audit totals and handled ledger contention
with HTTP 503 and a retry interval. The initial failures and final results are
recorded below.

Checks ran through SSH to `zczhao`, using `/home/zczhao/lightrag-graph-platform/var/pilot-06-compose.sh exec -T api python -` against the container’s loopback listener on port 9680. The API was checked against `final-pilot-06-v1`. Entity identities, Alias text, cursors, response bodies, and credentials are omitted. Read authentication and semantic search were disabled. Admin authentication was configured.

## Readiness and metrics

- At 07:10 UTC, `/live` and `/health` returned 200 while `/ready` returned 503 with `ready=false` and `sync_in_progress=true`. `/metrics` returned 200 and exposed `lgp_up=1`, `lgp_ready=0`, and `lgp_sync_in_progress=1`. Main separately observed 503 from a real graph search before publication. The listener briefly refused connections during monitoring.
- Between 07:14 and 07:18 UTC, `/live`, `/health`, `/ready`, and `/metrics` returned 200. Readiness reported the expected version, initialized schema, zero schema warnings, and a clear sync gate. Prometheus metrics reported `lgp_up=1`, `lgp_ready=1`, and `lgp_sync_in_progress=0`. The graph version label matched readiness, and the analysis version label was present.
- The published graph and Quality summaries returned 200 on sequential checks. The following count gauges matched the pilot build and the API summaries.

| Count | Published value |
| --- | ---: |
| Entities | 290,075 |
| Graph relationships | 407,568 |
| Degree-zero entities | 55,521 |
| Degree-one entities | 136,871 |
| Unresolved evidence references | 0 |

## Graph, frontend, and analysis checks

| Case | Live evidence |
| --- | --- |
| Exact lookup | Canonical ID and original source ID resolved to the same entity. Searching by original source ID and display name returned that entity. Degree-zero and degree-one samples also resolved by ID and name, with zero and one neighbor respectively. The isolated listing returned the degree-zero sample. The eligible pilot data yielded no fixture with distinct normalized source ID and display name, so these searches exercised `exact_id` precedence. An independent `exact_name` match-reason case remains untested. |
| Moderate-degree paging | The default page returned 30 items. Three pages returned 30 items each, with 90 distinct neighbors and an exhausted terminal cursor. The first page and continuation replayed identically. The ordered neighbor IDs and edge keys matched a direct Neo4j read. |
| High-degree first page | A degree-1,643 entity returned 30 neighbors and a continuation cursor. The replay, ordered IDs, and edge keys matched. The total matched both the direct relationship count and the distinct neighbor count. |
| Neighbor validation | A malformed cursor and a cursor reused with the wrong sort returned 400. Limits of 0 and 101, a nonnumeric limit, and an invalid sort returned 422. |
| Frontend | Root returned 200 and served the built SPA. Its JavaScript and CSS assets each returned 200 with the expected content types. A missing asset returned 404. |
| Component and Core | The analysis overview returned 200. All 290,075 entities had Component and Core assignments. Two Component cursor pages with a limit of five had stable order and no repeated component IDs. Malformed cursors and an inverted node range returned 400. A cursor limit of 101 returned 422. Component and Core each honored the requested 25-node and 15-edge bounds. Both rejected node limits of 1,001 and edge limits of 2,501 with 422. Core exposes a bounded subset route. |

## Admin transitions and cleanup

- **Alias.** One unique Alias with source `pilot-06-acceptance` was created as `candidate`, approved, and restored to `rejected` through the API. All three writes returned 201. Alias ledger search and entity-detail projection agreed after each write. Searching the Alias yielded zero matches for the target while candidate, one `alias` match while approved, and zero after rejection. The single rejected ledger row and projected Alias remain as the authorized audit trace.
- **Quality review.** One previously untouched degree-one entity went through `needs_review`, `quarantined`, release to `needs_review`, and restoration to `unreviewed`. All four writes returned 200. Direct Neo4j reads confirmed the persisted review and quarantine state because the audit listing was unavailable. Entity detail remained readable throughout. The degree and neighbor response were unchanged. Restoring `unreviewed` retained the API’s review actor, timestamp, and released quarantine state as the authorized audit trace.
- The before-and-after API summaries and direct Neo4j counts confirmed that entity count, graph relationship count, and degree-zero and degree-one counts were unchanged after each mutation sequence.

## Audit and ledger contention retest

- **Quality audit listing.** The initial listing returned 500 because Neo4j rejected
  the infix `NOT IN` evidence predicate. After correcting the predicate, the live
  test found that an unconditional conflict clause excluded entities from the
  default listing. The final image returned 55,521 Degree 0 entities and 136,871
  Degree 1 entities, two nonoverlapping pages per degree, zero conflicts for the
  `conflict_only` filter, and valid rows for the resolved-evidence filter.
  Malformed audit cursors returned 400.
- **Ledger contention.** Concurrent Alias updates originally caused
  `LedgerLockBusyError` to surface as 500. In the final image, a test held the
  ledger write lock without modifying data. `/api/graph/stats` and
  `/api/aliases/search` both returned 503 with `Retry-After: 1` and returned
  200 after the lock was released.
- **Harness correction.** An initial review probe used the entity-detail route prefix and received 405. The deployed OpenAPI confirmed the Quality route prefix. The four successful review writes above used the corrected route.
