# LightRAG Graph Platform pilot 06 diagnostic

Read-only inspection on 2026-11-20 around 06:35 UTC via SSH to `zczhao`, working in `/home/zczhao/lightrag-graph-platform`. The pilot ledger has a prepared version, a failed change batch, and a failed sync job at checkpoint 0. Its published tables are empty. Docker reports Neo4j healthy. The API container is absent and its loopback health request fails with connection refused.

## Deployed services and volumes

The Docker Compose project label `lightrag-graph-platform` returned two containers. `lightrag-graph-platform-neo4j-1` was running and healthy, with HTTP on `127.0.0.1:17474` and Bolt on `127.0.0.1:17687`. `lightrag-graph-platform-var-init-1` exited 0 at 03:20:26 UTC on November 20. A direct request to `127.0.0.1:9680/health` returned curl exit 7.

| Docker volume | Observed mount |
| --- | --- |
| `lightrag-graph-platform_pilot_final_graph_var` | Neo4j `/import` (read-only), exited initializer `/app/var` |
| `lightrag-graph-platform_pilot_final_neo4j_data` | Neo4j `/data` |
| `lightrag-graph-platform_pilot_final_neo4j_logs` | Neo4j `/logs` |

The three volumes use the local driver and resolve under `/home/docker/docker/volumes/<volume>/_data`. The exited initializer also had a legacy bind from `/tmp/lgp-empty-legacy`. The project volume list included `lightrag-graph-platform_neo4j_data` and `lightrag-graph-platform_neo4j_logs` without `pilot_final`; neither is mounted by the inspected containers.

The host checkout's `var/` holds snapshot `03bf595caeb9f2e2d1dc` and a 755,773,440-byte ledger. The pilot volume holds `final-pilot-06-v1` and a 2,775,855,104-byte ledger. Use the mounted pilot volume for pilot diagnostics and backups.

## Image and source identity

| Observed reference | Image ID |
| --- | --- |
| Running Neo4j, `neo4j:5.26.32-community` | `sha256:a6ac4fbb3863670c42fd72cb8fbcb500ba5c2e67538eaac98e45f56936807c81` |
| Current local platform tag, `lightrag-graph-platform:local` | `sha256:dccb41575aeb0b7ed8269d584c3579ec6f2874cc3d4f26dfb1190d045b4a70a8` |
| Exited initializer's image | `sha256:0d450087d88aa691aaf617cc7e344d654e0b606bc24f88985f1ae7d22e344cf8` |

Docker reported no repository digest for these images. Both platform images lacked OCI source and revision labels, and no Git checkout metadata was visible in the deployment directory. The image used by the former API or verifier could not be established.

The SHA-256 of the sorted per-file checksum listing for `src/**/*.py` was `8bd56a8993354ecd8e321bfc932fce41b5e059e1022665aec39e8df4ccd326db` on the host, `27cf23e02f8471a642ed43d26000efe9370c8808bc9091158a02c019391f4711` in the current local tag, and `3acb079f78de3065f50da1b1c43d217522e79fee50b18d2cc98764005ea089fa` in the initializer image. Against the host source, the current tag differs in `__init__.py` and `graphml.py`. The initializer image differs in `__init__.py`, `graph_store.py`, `ledger.py`, and `sync.py`.

## Pilot artifacts and ledger

Paths below are relative to the pilot graph volume.

| Artifact | Observed identity |
| --- | --- |
| `lake/manifests/lightrag-biomedical/final-pilot-06-v1.json` | SHA-256 `9c5afca1698c456a2464559e6de9764eb686a2cc25ee01e1596b17fec56488d8`, created 2026-11-19 16:56:02 UTC, exporter version `2` |
| `graph-build/neo4j-import/build-report.json` | SHA-256 `7b1fc102a4442cfe8f3465b148169f817f09bde0aa7a3162bc73acb0ae59c784`, started 2026-11-19 16:57:14 UTC, completed 20:03:58 UTC |

Both identify dataset `lightrag-biomedical`, snapshot `final-pilot-06-v1`, and shard `06`. The manifest and ledger agree on shard snapshot `274a1ae883fc93b77e85` and recorded GraphML SHA-256 `acdbdc7578e9dbefe4ee500e4bfa2adc1c67df79255e4291d3e707cbedf9cff3`. The manifest records six source-set files totaling 860,475,846 bytes and source-set SHA-256 `7287ff4f68b1e1d64813afd39af3e4a52d1efa39ae92c4329645af6c8ebe1d0a`. Its `06-entities/vdb_entities.json` vector snapshot exists (2,516,687,117 bytes). The manifest records `text-embedding-v4`, 1,024 dimensions, and vector file SHA-256 `22dd792171ceca7e9c77b33edc3789bbb1456cabae0c2e38f9114347adb64151`. The vector record count and model version fields are null in the manifest. The source-file hashes are recorded metadata and were not recomputed during this inspection.

The build report records 290,075 nodes, 407,568 edges, 55,521 isolated nodes, 136,871 degree-one nodes, 1,110,335 evidence references, 290,069 vectors for 290,069 entities, and zero dangling edges, duplicate edges removed, unresolved references, entity conflicts, or edge conflicts. Direct ledger row counts agree for entity occurrences, edge occurrences, evidence references, and vectors. The ledger also contains 14,327 chunks and zero alias candidates.

| Ledger table | Observed state |
| --- | --- |
| `shard_snapshots`, `current_snapshots` | One row each for shard `06` and snapshot `274a1ae883fc93b77e85` |
| `prepared_versions` | One row for `final-pilot-06-v1`, state `prepared` |
| `published_snapshots`, `published_versions` | Zero rows in both tables |
| `change_batches` | One row, `6f375b2b40919fa96b9781ce3467c5ab7bd23f22134d40ae80d0ffb240e30196`, state `failed`, previous snapshot null |
| `sync_jobs` | One row, `66a395d05c8a874f5b3c3562`, shard scope `__all__`, snapshot `final-pilot-06-v1`, status `failed`, checkpoint `0`, last update 2026-11-20 04:34:33.986099 UTC |

DuckDB 1.4.3 opened the ledger with `read_only=True` inside a transient, network-disabled container with a read-only root filesystem and pilot volume. No ledger WAL was present at inspection time. The app entrypoint was bypassed and no service or data initialization ran.

## Neo4j state and verifier evidence

An authenticated, read-only Bolt check confirmed `sync_in_progress=true`, job ID
`66a395d05c8a874f5b3c3562`, and absent graph and analysis versions. The job ID is the one
marked failed at checkpoint 0 in DuckDB. No active verifier was found in the pilot
Compose project. The old code closed the read gate before verification and left it
closed when verification failed. Neo4j counts were 290,075 `Entity` nodes and
407,568 `RELATED_TO` relationships. The entity ID, relationship key, full-text and
embedding indexes were online.

A filename search in the deployment tree, pilot volume, Neo4j log volume, and project-named files under `/tmp` found no previous verifier output. Filtered output from the two present containers contained neither verifier keywords nor the failed sync job ID. The Neo4j query log was empty. The exception, mismatching records or counts, and former verifier exit status remain unknown.

The pilot used environment overrides for the three volumes and Neo4j ports. A
plain Compose invocation from a fresh SSH session selected an empty default
`graph_var` volume. The pilot-scoped wrapper on the host is
`/home/zczhao/lightrag-graph-platform/var/pilot-06-compose.sh`.

## Backup and type repair

The pilot backup is at
`/home/zczhao/lightrag-graph-platform/var/pilot-06-backup-20261120-143727`.
Both Neo4j database dumps loaded successfully into the isolated
`restore-check/neo4j-data` directory. The restored ledger opened read-only,
reported `final-pilot-06-v1` in state `prepared`, and contained 1,110,335 evidence
references. The archive listing contains the graph build report and the Manifest.
SHA-256 verification succeeded for the two Neo4j dumps and the graph volume archive.

Neo4j 5.26 `PROFILE` showed `NodeUniqueIndexSeek` for `Entity.id` and
`DirectedRelationshipUniqueIndexSeek` for `RELATED_TO.edge_key`. It also showed
that the legacy CSV import stored degree, counts and weights as strings.
`repair_legacy_import_types.py` validated the database ID, the prepared graph
version, the closed read gate and both counts before converting numeric properties.
After conversion, all 290,075 nodes and 407,568 relationships remained, with zero
legacy numeric strings in scope. The detailed result is in
`/home/zczhao/lightrag-graph-platform/var/pilot-06-import-type-repair.json`.

The API container was recreated with the pilot volume and existing loopback
binding. Before publication, both `/live` and `/health` returned 200.
`/ready` returned 503 with `status=busy` and `graph_version=unpublished`.

## Verification and publication

The [read-only verification report](pilot-06/verification_report.json) and
[publication report](pilot-06/publication_report.json) scanned all 290,075
entities and 407,568 relationships with no missing, surplus or mismatching
records. Their projection digest, database ID, Manifest digest and build report
digest agree. The standalone run took 166.086 seconds with 1.34 GiB peak process
RSS. The [container samples](pilot-06/verification_resources.tsv) show up to
4.72 GiB of Neo4j memory and 106 MiB of API memory. Temporary-disk peak was not
sampled. The verifier records key ranges and writes mismatch records to disk.

The publishing run took 163.463 seconds and recovered the failed job. After
publication, `GraphState.sync_in_progress=false` and `/ready` returned HTTP
200 for `final-pilot-06-v1`. The publication image was
`sha256:923e6c6f08d32fc273cab7c5a1b622276ca253e0e53610bf456de6e22e5e7c96`.

## Live acceptance and eight-shard preflight

- The [evidence report](pilot-06/evidence_e2e_report.json) confirmed 50 of 50
  edge-to-source links against the original LightRAG KV text. The sample covers
  25 single-source and 25 multiple-source links.
- The [analysis report](pilot-06/analysis_report.json) records WCC, K-core and
  Leiden for the published version. The final
  [API acceptance report](pilot_api_acceptance.md) covers search, neighbor
  pagination, Alias and audit transitions, frontend assets, structural limits,
  the corrected Degree 0/1 listing, and ledger contention. The API image after
  these fixes is `sha256:fb78395880200ce0c95687041b0226e948c84eb35a1f82f6e0d2c6ec5ca23d24`.
- Compose resolves an independent eight-shard project, graph volume, Neo4j data
  and log volumes, and loopback ports. All eight source shards have GraphML
  and vector files, and their vector headers declare 1,024 dimensions. The
  upstream configuration identifies `text-embedding-v4`. Historical model
  revisions for the existing vectors and a fresh coherent eight-shard snapshot
  remain unverified. Full data import and cutover have not started.

## Backup procedure

1. Coordinate a maintenance window and quiesce every writer, including any one-off import, verification, sync, or analytics jobs. Confirm the API remains absent or is stopped. Record the volume names, image IDs, artifact checksums, and available live graph state before making changes. Choose a protected backup destination outside the pilot volumes and check capacity for the multi-gigabyte artifacts, database copy, and restore validation.
2. With writes quiesced, archive the entire pilot graph volume from a read-only mount. Preserve ownership and permissions, all lake snapshots and vectors, the ledger and any associated WAL present at backup time, staging data, import CSVs, and build report. If collecting the runbook's alias export, write it to protected backup storage. The observed alias table contains zero rows.
3. Stop the pilot Neo4j cleanly during the window. Use the recorded Neo4j image to make an offline `neo4j-admin database dump` of `neo4j` from the pilot data volume. Preserve a cold copy of the entire data volume if recovery needs the `system` database and DBMS metadata. Preserve the pilot logs separately with restricted access. A live filesystem tar of Neo4j is unsuitable as a consistent database backup.
4. Hash the exports and test them on isolated restore volumes. Verify the manifest and vector files, open the restored ledger read-only, and compare its identifiers and counts with this baseline. Load the Neo4j dump with the same image, then compare `GraphState` and actual counts against the captured live baseline. Preserve any review or quarantine state in Neo4j. Retain the verified backups before attempting repair or publication.
