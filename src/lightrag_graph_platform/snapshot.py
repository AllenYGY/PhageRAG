"""Create a coherent, hash-addressed snapshot from LightRAG shard stores."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from lightrag_graph_platform.io import (
    copy_file_atomic,
    read_json,
    sha256_file,
    write_json_atomic,
)
from lightrag_graph_platform.models import (
    ShardSnapshot,
    SnapshotFile,
    SnapshotManifest,
    SourceSetMetadata,
    UpstreamMetadata,
    VectorStoreMetadata,
)
from lightrag_graph_platform.vectors import inspect_vector_store

StoreRole = Literal[
    "graph",
    "entity_chunks",
    "relation_chunks",
    "text_chunks",
    "full_docs",
    "doc_status",
]
SourceIdentity = tuple[int, int, int, int, int, int]
SNAPSHOT_EXPORTER_VERSION = "2"

STORE_FILES: dict[StoreRole, str] = {
    "graph": "graph_chunk_entity_relation.graphml",
    "entity_chunks": "kv_store_entity_chunks.json",
    "relation_chunks": "kv_store_relation_chunks.json",
    "text_chunks": "kv_store_text_chunks.json",
    "full_docs": "kv_store_full_docs.json",
    "doc_status": "kv_store_doc_status.json",
}


@dataclass(frozen=True)
class _SourceSpec:
    label: str
    path: Path
    role: StoreRole | None = None


def create_snapshot(
    source_root: Path,
    output_root: Path,
    dataset_id: str,
    shards: tuple[str, ...],
    *,
    snapshot_id: str | None = None,
    upstream_version: str | None = None,
    upstream_config_path: Path | None = None,
    upstream_config_sha256: str | None = None,
    vector_store_paths: Mapping[str, Path] | None = None,
    vector_model: str | None = None,
    vector_model_version: str | None = None,
    vector_record_counts: Mapping[str, int] | None = None,
) -> SnapshotManifest:
    if not source_root.is_dir():
        raise FileNotFoundError(f"shard root does not exist: {source_root}")
    if not shards:
        raise ValueError("at least one shard is required")
    _validate_shards(shards)
    timestamp = datetime.now(UTC)
    required_sources: dict[str, list[_SourceSpec]] = {}
    for shard in shards:
        shard_store = source_root / f"rag_storage_shard_{shard}"
        if not shard_store.is_dir():
            raise FileNotFoundError(f"shard directory does not exist: {shard_store}")
        shard_files: list[_SourceSpec] = []
        for role, filename in STORE_FILES.items():
            source_path = shard_store / filename
            if not source_path.is_file():
                raise FileNotFoundError(f"required store file is missing: {source_path}")
            shard_files.append(_SourceSpec(label=role, path=source_path, role=role))
        required_sources[shard] = shard_files

    vector_paths = dict(vector_store_paths or {})
    if any(not name.strip() for name in vector_paths):
        raise ValueError("vector store names cannot be empty")
    invalid_vector_names = [
        name for name in vector_paths if not re.fullmatch(r"[A-Za-z0-9._-]+", name)
    ]
    if invalid_vector_names:
        raise ValueError(
            f"vector store names must be portable file-name components: "
            f"{invalid_vector_names}"
        )
    if len(vector_paths) != len(vector_store_paths or {}):
        raise ValueError("vector store names must be unique")
    for path in vector_paths.values():
        if not path.is_file():
            raise FileNotFoundError(f"vector store does not exist: {path}")
    if upstream_config_path is not None and not upstream_config_path.is_file():
        raise FileNotFoundError(
            f"upstream configuration file does not exist: {upstream_config_path}"
        )

    optional_specs = [
        *(
            [_SourceSpec(label="upstream_config", path=upstream_config_path)]
            if upstream_config_path is not None
            else []
        ),
        *[
            _SourceSpec(label=f"vector:{name}", path=path)
            for name, path in vector_paths.items()
        ],
    ]
    all_specs = [
        source_spec
        for shard in shards
        for source_spec in required_sources[shard]
    ] + optional_specs
    source_identities = _capture_source_set(all_specs)
    digests: dict[Path, str] = {}
    for source_spec in all_specs:
        _assert_source_unchanged(source_spec.path, source_identities)
        digests[source_spec.path] = sha256_file(source_spec.path)
        _assert_source_unchanged(source_spec.path, source_identities)
    _assert_source_set_unchanged(source_identities)

    config_digest = (
        digests[upstream_config_path]
        if upstream_config_path is not None
        else upstream_config_sha256
    )
    if (
        upstream_config_path is not None
        and upstream_config_sha256 is not None
        and config_digest != upstream_config_sha256
    ):
        raise ValueError("upstream configuration fingerprint does not match the file")
    upstream = (
        UpstreamMetadata(
            version=upstream_version,
            config_sha256=config_digest,
        )
        if upstream_version is not None or config_digest is not None
        else None
    )
    vector_stores = _vector_metadata(
        source_root,
        vector_paths,
        source_identities,
        digests,
        vector_model=vector_model,
        vector_model_version=vector_model_version,
        record_counts=vector_record_counts or {},
    )
    _assert_source_set_unchanged(source_identities)

    planned_ids = {
        shard: _shard_snapshot_id(
            [
                SnapshotFile(
                    role=_required_role(source_spec),
                    source_path=source_spec.path.relative_to(source_root),
                    snapshot_path=Path(),
                    sha256=digests[source_spec.path],
                    byte_size=source_identities[source_spec.path][2],
                )
                for source_spec in required_sources[shard]
            ]
        )
        for shard in shards
    }
    manifest_id = snapshot_id or _manifest_snapshot_id(
        SNAPSHOT_EXPORTER_VERSION,
        [(shard, planned_ids[shard]) for shard in shards],
        upstream,
        vector_stores,
    )
    vector_stores = tuple(
        store.model_copy(
            update={
                "snapshot_path": (
                    Path("snapshots")
                    / dataset_id
                    / manifest_id
                    / "vector-stores"
                    / store.name
                    / store.source_path.name
                )
            }
        )
        for store in vector_stores
    )
    manifest_path = output_root / "manifests" / dataset_id / f"{manifest_id}.json"
    if manifest_path.is_file():
        existing = SnapshotManifest.model_validate(read_json(manifest_path))
        validate_snapshot(existing, lake_root=output_root)
        return existing.model_copy(update={"lake_root": output_root})

    planned_shards: list[ShardSnapshot] = []
    for shard in shards:
        files: list[SnapshotFile] = []
        for source_spec in required_sources[shard]:
            digest = digests[source_spec.path]
            byte_size = source_identities[source_spec.path][2]
            target = (
                output_root
                / "snapshots"
                / dataset_id
                / manifest_id
                / f"shard-{shard}"
                / STORE_FILES[_required_role(source_spec)]
            )
            if target.is_file():
                if sha256_file(target) != digest:
                    raise ValueError(f"immutable snapshot path has a different file: {target}")
            else:
                _assert_source_unchanged(source_spec.path, source_identities)
                copy_file_atomic(source_spec.path, target)
                _assert_source_unchanged(source_spec.path, source_identities)
            if target.stat().st_size != byte_size or sha256_file(target) != digest:
                raise ValueError(f"snapshot copy failed verification: {target}")
            files.append(
                SnapshotFile(
                    role=_required_role(source_spec),
                    source_path=source_spec.path.relative_to(source_root),
                    snapshot_path=target.relative_to(output_root),
                    sha256=digest,
                    byte_size=byte_size,
                )
            )
        planned_shards.append(
            ShardSnapshot(
                dataset_id=dataset_id,
                shard_id=shard,
                snapshot_id=planned_ids[shard],
                source_root=source_root,
                created_at=timestamp,
                files=tuple(files),
            )
        )
    _assert_source_set_unchanged(source_identities)
    for store in vector_stores:
        if store.snapshot_path is None:
            raise ValueError(f"vector store {store.name!r} has no snapshot path")
        source_path = source_root / store.source_path
        snapshot_path = output_root / store.snapshot_path
        if snapshot_path.is_file():
            if sha256_file(snapshot_path) != store.sha256:
                raise ValueError(
                    f"immutable vector snapshot path has a different file: "
                    f"{snapshot_path}"
                )
        else:
            _assert_source_unchanged(source_path, source_identities)
            copy_file_atomic(source_path, snapshot_path)
            _assert_source_unchanged(source_path, source_identities)
        if (
            snapshot_path.stat().st_size != store.byte_size
            or sha256_file(snapshot_path) != store.sha256
        ):
            raise ValueError(f"vector snapshot copy failed verification: {snapshot_path}")
    _assert_source_set_unchanged(source_identities)
    source_set = _source_set_metadata(tuple(planned_shards))
    manifest = SnapshotManifest(
        dataset_id=dataset_id,
        snapshot_id=manifest_id,
        created_at=timestamp,
        exporter_version=SNAPSHOT_EXPORTER_VERSION,
        shards=tuple(planned_shards),
        source_set=source_set,
        upstream=upstream,
        vector_stores=vector_stores,
        lake_root=output_root,
    )
    write_json_atomic(manifest_path, manifest.model_dump(mode="json"))
    validate_snapshot(manifest, lake_root=output_root)
    return manifest


def validate_snapshot(
    manifest: SnapshotManifest, *, lake_root: Path | None = None
) -> None:
    root = lake_root or manifest.lake_root
    if not manifest.shards:
        raise ValueError("snapshot manifest must contain at least one shard")
    for shard in manifest.shards:
        if not re.fullmatch(r"\d{2}", shard.shard_id):
            raise ValueError(f"shard ID must be two digits: {shard.shard_id!r}")
        roles = {entry.role for entry in shard.files}
        if roles != set(STORE_FILES):
            raise ValueError(f"shard {shard.shard_id} does not contain every required store")
        for entry in shard.files:
            path = resolve_snapshot_path(entry, lake_root=root)
            if not path.is_file():
                raise FileNotFoundError(f"snapshot file disappeared: {path}")
            if path.stat().st_size != entry.byte_size:
                raise ValueError(f"snapshot file size changed: {path}")
            if sha256_file(path) != entry.sha256:
                raise ValueError(f"snapshot file hash changed: {path}")
    if manifest.source_set is not None:
        expected_source_set = _source_set_metadata(manifest.shards)
        if manifest.source_set != expected_source_set:
            raise ValueError("snapshot source-set metadata does not match its files")
    vector_names = [store.name for store in manifest.vector_stores]
    if len(vector_names) != len(set(vector_names)):
        raise ValueError("snapshot vector store names must be unique")
    for store in manifest.vector_stores:
        if store.source_path.is_absolute() or ".." in store.source_path.parts:
            raise ValueError(
                f"vector store source path must be portable and relative: {store.source_path}"
            )
        if store.snapshot_path is not None:
            if store.snapshot_path.is_absolute() or ".." in store.snapshot_path.parts:
                raise ValueError(
                    "vector snapshot path must be portable and relative: "
                    f"{store.snapshot_path}"
                )
            if root is None:
                raise ValueError(
                    "relative vector snapshot paths require the lake root"
                )
            path = (root / store.snapshot_path).resolve()
            if not path.is_relative_to(root.resolve()):
                raise ValueError(
                    f"vector snapshot path escapes the lake root: {store.snapshot_path}"
                )
            if not path.is_file():
                raise FileNotFoundError(f"snapshot vector file disappeared: {path}")
            if path.stat().st_size != store.byte_size or sha256_file(path) != store.sha256:
                raise ValueError(f"snapshot vector file changed: {path}")


def shard_file_path(
    shard: ShardSnapshot, role: str, *, lake_root: Path | None = None
) -> Path:
    for entry in shard.files:
        if entry.role == role:
            return resolve_snapshot_path(entry, lake_root=lake_root)
    raise KeyError(f"shard {shard.shard_id} has no {role} file")


def resolve_snapshot_path(entry: SnapshotFile, *, lake_root: Path | None) -> Path:
    if entry.snapshot_path.is_absolute():
        return entry.snapshot_path
    if lake_root is None:
        raise ValueError(
            "relative snapshot paths require the lake root; locate the manifest under "
            "<lake>/manifests/<dataset>/"
        )
    root = lake_root.resolve()
    target = (root / entry.snapshot_path).resolve()
    if not target.is_relative_to(root):
        raise ValueError(
            f"snapshot path escapes the lake root: {entry.snapshot_path}"
        )
    return target


def manifest_lake_root(manifest_path: Path) -> Path:
    resolved = manifest_path.resolve()
    if len(resolved.parents) < 3:
        raise ValueError(
            "manifest path is not inside <lake>/manifests/<dataset>/: "
            f"{manifest_path}"
        )
    return resolved.parents[2]


def _shard_snapshot_id(files: list[SnapshotFile]) -> str:
    payload = json.dumps(
        [[entry.role, entry.sha256, entry.byte_size] for entry in files],
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    return hashlib.sha256(payload).hexdigest()[:20]


def _manifest_snapshot_id(
    exporter_version: str,
    shards: list[tuple[str, str]],
    upstream: UpstreamMetadata | None,
    vector_stores: tuple[VectorStoreMetadata, ...],
) -> str:
    payload = json.dumps(
        {
            "exporter_version": exporter_version,
            "shards": [
                [shard_id, snapshot_id]
                for shard_id, snapshot_id in sorted(shards)
            ],
            "upstream": upstream.model_dump(mode="json") if upstream else None,
            "vector_stores": [
                store.model_dump(mode="json")
                for store in sorted(vector_stores, key=lambda item: item.name)
            ],
        },
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    return hashlib.sha256(payload).hexdigest()[:20]


def _source_set_metadata(shards: tuple[ShardSnapshot, ...]) -> SourceSetMetadata:
    payload = json.dumps(
        [
            [
                shard.shard_id,
                [
                    [entry.role, entry.sha256, entry.byte_size]
                    for entry in sorted(shard.files, key=lambda item: item.role)
                ],
            ]
            for shard in sorted(shards, key=lambda item: item.shard_id)
        ],
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    files = [entry for shard in shards for entry in shard.files]
    return SourceSetMetadata(
        sha256=hashlib.sha256(payload).hexdigest(),
        file_count=len(files),
        byte_size=sum(entry.byte_size for entry in files),
    )


def _vector_metadata(
    source_root: Path,
    paths: Mapping[str, Path],
    identities: Mapping[Path, SourceIdentity],
    digests: Mapping[Path, str],
    *,
    vector_model: str | None,
    vector_model_version: str | None,
    record_counts: Mapping[str, int],
) -> tuple[VectorStoreMetadata, ...]:
    unknown_count_names = set(record_counts).difference(paths)
    if unknown_count_names:
        names = ", ".join(sorted(unknown_count_names))
        raise ValueError(f"vector record counts supplied for unknown stores: {names}")
    metadata = []
    for name, path in sorted(paths.items()):
        _assert_source_unchanged(path, identities)
        inspected = inspect_vector_store(path)
        _assert_source_unchanged(path, identities)
        count = record_counts.get(name)
        if count is not None and count < 0:
            raise ValueError(f"vector record count cannot be negative: {name}")
        relative_path = path.resolve().relative_to(source_root.resolve())
        metadata.append(
            VectorStoreMetadata(
                name=name,
                source_path=relative_path,
                sha256=digests[path],
                byte_size=identities[path][2],
                embedding_dim=(
                    int(inspected["embedding_dim"])
                    if inspected["embedding_dim"] is not None
                    else None
                ),
                record_count=count,
                model=vector_model,
                model_version=vector_model_version,
            )
        )
    return tuple(metadata)


def _validate_shards(shards: tuple[str, ...]) -> None:
    invalid = [shard for shard in shards if not re.fullmatch(r"\d{2}", shard)]
    if invalid:
        raise ValueError(f"shard IDs must be two digits: {invalid!r}")
    if len(shards) != len(set(shards)):
        raise ValueError("duplicate shard IDs are not allowed")


def _capture_source_set(sources: list[_SourceSpec]) -> dict[Path, SourceIdentity]:
    identities = {}
    for source in sources:
        try:
            identities[source.path] = _source_signature(source.path)
        except OSError as exc:
            raise RuntimeError(
                f"source set changed while establishing the snapshot barrier: {source.path}"
            ) from exc
    return identities


def _assert_source_set_unchanged(identities: Mapping[Path, SourceIdentity]) -> None:
    for path in identities:
        _assert_source_unchanged(path, identities)


def _assert_source_unchanged(
    path: Path, identities: Mapping[Path, SourceIdentity]
) -> None:
    try:
        current = _source_signature(path)
    except OSError as exc:
        raise RuntimeError(f"source set changed during snapshot creation: {path}") from exc
    if current != identities[path]:
        raise RuntimeError(f"source set changed during snapshot creation: {path}")


def _required_role(source: _SourceSpec) -> StoreRole:
    if source.role is None:
        raise ValueError(f"source role is unavailable: {source.path}")
    return source.role


def _source_signature(path: Path) -> SourceIdentity:
    status = path.stat()
    return (
        status.st_dev,
        status.st_ino,
        status.st_size,
        status.st_mtime_ns,
        status.st_ctime_ns,
        status.st_mode,
    )
