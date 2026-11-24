"""Read-only access to a validated, immutable hierarchy bundle."""

from __future__ import annotations

import base64
import hashlib
import json
import re
import stat
from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass
from itertools import combinations
from pathlib import Path
from threading import Lock
from typing import Any, Literal

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel, Field

from lightrag_graph_platform.io import read_json, sha256_file

_NODES = "hierarchy_nodes.parquet"
_MEMBERSHIP = "community_membership.parquet"
_EDGES = "community_edges.parquet"
_ENTITIES = "entities.parquet"
_FROZEN = "frozen-manifest.json"
_MANIFEST = "manifest.json"
_FILES = (_MANIFEST, _FROZEN, _NODES, _MEMBERSHIP, _EDGES, _ENTITIES)
_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_SnapshotIdentity = tuple[str, str, str]


class HierarchyNotFound(LookupError):
    pass


class InvalidHierarchyCursor(ValueError):
    pass


class HierarchyUnavailable(RuntimeError):
    pass


class HierarchyItem(BaseModel):
    id: str = Field(min_length=1)
    parent_id: str | None
    level: int = Field(ge=0)
    kind: Literal["component", "community", "entity"]
    member_count: int = Field(ge=1)
    name: str | None = None
    entity_type: str | None = None


class HierarchyEdge(BaseModel):
    source_id: str
    target_id: str
    edge_count: int = Field(ge=1)


class HierarchyPage(BaseModel):
    graph_version: str
    hierarchy_version: str
    summary_version: None
    stale_analysis: Literal[False]
    breadcrumb: list[HierarchyItem]
    items: list[HierarchyItem]
    edges: list[HierarchyEdge]
    next_cursor: str | None
    total: int


@dataclass
class _Bundle:
    graph_version: str
    hierarchy_version: str
    published_snapshots: tuple[_SnapshotIdentity, ...] | None
    groups: dict[str, HierarchyItem]
    children: dict[str | None, list[str]]
    members: dict[str, list[str]]
    entities: dict[str, tuple[str | None, str | None]]
    edges: dict[tuple[str, str], int]

    def page(
        self, parent_id: str | None, cursor: str | None, limit: int, edge_limit: int
    ) -> HierarchyPage:
        if parent_id is not None and parent_id not in self.groups:
            raise HierarchyNotFound("hierarchy node not found")

        breadcrumb: list[HierarchyItem] = []
        ancestor = parent_id
        while ancestor is not None:
            item = self.groups[ancestor]
            breadcrumb.append(item)
            ancestor = item.parent_id
        breadcrumb.reverse()

        entity_ids = self.members.get(parent_id) if parent_id is not None else None
        ids = entity_ids if entity_ids is not None else self.children.get(parent_id, [])
        scope = (self.hierarchy_version, parent_id)
        offset = _decode_cursor(cursor, scope, len(ids)) if cursor is not None else 0
        page_ids = ids[offset : offset + limit]
        end = offset + len(page_ids)
        edges: list[HierarchyEdge] = []
        if entity_ids is not None:
            items = []
            for entity_id in page_ids:
                name, entity_type = self.entities[entity_id]
                entity = HierarchyItem(
                    id=entity_id,
                    parent_id=parent_id,
                    level=breadcrumb[-1].level + 1,
                    kind="entity",
                    member_count=1,
                )
                if name is not None:
                    entity.name = name
                if entity_type is not None:
                    entity.entity_type = entity_type
                items.append(entity)
        else:
            items = [self.groups[node_id] for node_id in page_ids]
            # At most 4,950 pair lookups for a 100-item page.
            for source, target in combinations(sorted(page_ids), 2):
                if len(edges) >= edge_limit:
                    break
                count = self.edges.get((source, target))
                if count is not None:
                    edges.append(
                        HierarchyEdge(source_id=source, target_id=target, edge_count=count)
                    )
        return HierarchyPage(
            graph_version=self.graph_version,
            hierarchy_version=self.hierarchy_version,
            summary_version=None,
            stale_analysis=False,
            breadcrumb=breadcrumb,
            items=items,
            edges=edges,
            next_cursor=_encode_cursor(scope, end) if end < len(ids) else None,
            total=len(ids),
        )


class HierarchyBrowser:
    def __init__(self, path: Path, dataset_id: str, edge_limit: int) -> None:
        self.path = path
        self.dataset_id = dataset_id
        self.edge_limit = edge_limit
        self._lock = Lock()
        self._cached: tuple[Path, tuple[tuple[int, ...], ...], _Bundle] | None = None
        self._expected_published_snapshots: tuple[_SnapshotIdentity, ...] | None = None

    def preload(
        self,
        graph_version: str,
        expected_published_snapshots: list[dict[str, str]] | None = None,
    ) -> str:
        """Eagerly validate the active bundle before serving hierarchy requests."""
        self._expected_published_snapshots = (
            _snapshot_identities(expected_published_snapshots, required=False)
            if expected_published_snapshots is not None
            else None
        )
        return self._validated_bundle(graph_version).hierarchy_version

    def page(
        self, graph_version: str, parent_id: str | None, cursor: str | None, limit: int
    ) -> HierarchyPage:
        bundle = self._validated_bundle(graph_version)
        return bundle.page(parent_id, cursor, limit, self.edge_limit)

    def target_scope(
        self,
        target_id: str,
        graph_version: str | None = None,
    ) -> tuple[str, bool]:
        bundle = self._validated_bundle(graph_version)
        return (
            bundle.hierarchy_version,
            target_id in bundle.groups or target_id in bundle.entities,
        )

    def _validated_bundle(self, graph_version: str | None) -> _Bundle:
        with self._lock:
            try:
                root = self.path.resolve(strict=True)
            except (FileNotFoundError, NotADirectoryError) as error:
                raise HierarchyNotFound("hierarchy bundle not found") from error
            except (OSError, RuntimeError) as error:
                raise HierarchyUnavailable("hierarchy bundle is unavailable") from error
            try:
                signature = _signature(root)
                cached = self._cached
                if cached is not None and cached[:2] == (root, signature):
                    bundle = cached[2]
                else:
                    self._cached = None
                    bundle = _load_bundle(root, self.dataset_id, graph_version)
                    if _signature(root) != signature:
                        raise ValueError("hierarchy artifacts changed during validation")
                    self._cached = (root, signature, bundle)
                if (
                    self._expected_published_snapshots is not None
                    and bundle.published_snapshots != self._expected_published_snapshots
                ):
                    raise ValueError(
                        "hierarchy published snapshots do not match the current graph"
                    )
                if self.path.resolve(strict=True) != root:
                    raise ValueError("hierarchy bundle changed during request")
            except (
                OSError,
                RuntimeError,
                ValueError,
                KeyError,
                TypeError,
                pa.ArrowException,
            ) as err:
                raise HierarchyUnavailable("hierarchy bundle failed validation") from err

        if graph_version is not None and bundle.graph_version != graph_version:
            raise HierarchyUnavailable("hierarchy bundle does not match the published graph")
        return bundle


def _signature(root: Path) -> tuple[tuple[int, ...], ...]:
    result = []
    for name in _FILES:
        entry = (root / name).lstat()
        if not stat.S_ISREG(entry.st_mode):
            raise ValueError("hierarchy artifacts must be regular files")
        result.append(
            (entry.st_dev, entry.st_ino, entry.st_size, entry.st_mtime_ns, entry.st_ctime_ns)
        )
    return tuple(result)


def _load_bundle(root: Path, dataset_id: str, graph_version: str | None) -> _Bundle:
    manifest = read_json(root / _MANIFEST)
    if manifest["status"] != "validated_offline" or manifest["schema_version"] != 1:
        raise ValueError("unsupported hierarchy manifest")
    manifest_graph_version = manifest["graph_version"]
    if (
        not isinstance(manifest_graph_version, str)
        or not _VERSION.fullmatch(manifest_graph_version)
    ):
        raise ValueError("invalid hierarchy graph version")
    if (
        (graph_version is not None and manifest_graph_version != graph_version)
        or manifest["dataset_id"] != dataset_id
    ):
        raise ValueError("hierarchy manifest does not match the published dataset and graph")
    version = manifest["hierarchy_version"]
    if not isinstance(version, str) or not _VERSION.fullmatch(version):
        raise ValueError("invalid hierarchy version")
    profile = manifest.get("profile")
    manifest_snapshots = _snapshot_identities(
        manifest.get("published_snapshots"),
        required=profile == "published_structure",
    )

    frozen_bytes = (root / _FROZEN).read_bytes()
    if hashlib.sha256(frozen_bytes).hexdigest() != manifest["frozen_manifest_sha256"]:
        raise ValueError("frozen manifest hash mismatch")
    frozen = json.loads(frozen_bytes)
    if (
        frozen["schema_version"] != 1
        or frozen["dataset_id"] != dataset_id
        or frozen["graph_version"] != manifest_graph_version
    ):
        raise ValueError("frozen manifest does not match the published dataset and graph")
    frozen_snapshots = _snapshot_identities(
        frozen.get("published_snapshots"),
        required=profile == "published_structure",
    )
    if frozen_snapshots != manifest_snapshots:
        raise ValueError("frozen and active snapshot identities differ")
    for name in (_NODES, _MEMBERSHIP, _EDGES):
        if sha256_file(root / name) != manifest["artifacts"][name]:
            raise ValueError("hierarchy artifact hash mismatch")
    if sha256_file(root / _ENTITIES) != frozen["files"][_ENTITIES]["sha256"]:
        raise ValueError("frozen entities hash mismatch")

    groups: dict[str, HierarchyItem] = {}
    children: dict[str | None, list[str]] = defaultdict(list)
    node_columns = ["id", "parent_id", "level", "kind", "member_count"]
    if "name" in pq.ParquetFile(root / _NODES).schema_arrow.names:
        node_columns.append("name")
    for row in _rows(root / _NODES, node_columns):
        if row.get("name") is None:
            row.pop("name", None)
        group = HierarchyItem.model_validate(row)
        if group.id in groups or group.kind == "entity":
            raise ValueError("invalid hierarchy group")
        groups[group.id] = group
        children[group.parent_id].append(group.id)
    for group in groups.values():
        if group.parent_id is None:
            if group.level != 0 or group.kind != "component":
                raise ValueError("invalid hierarchy root")
        else:
            parent = groups[group.parent_id]
            if group.level != parent.level + 1 or group.kind != "community":
                raise ValueError("invalid hierarchy group parent")
    for siblings in children.values():
        siblings.sort(key=lambda key: (-groups[key].member_count, key))

    entities: dict[str, tuple[str | None, str | None]] = {}
    for row in _rows(root / _ENTITIES, ["entity_id", "name", "entity_type"]):
        key = row["entity_id"]
        name, entity_type = row["name"], row["entity_type"]
        if (
            not isinstance(key, str)
            or not key
            or key in entities
            or (name is not None and not isinstance(name, str))
            or (entity_type is not None and not isinstance(entity_type, str))
        ):
            raise ValueError("invalid frozen entity")
        entities[key] = (name, entity_type)

    members: dict[str, list[str]] = defaultdict(list)
    seen = set()
    for row in _rows(root / _MEMBERSHIP, ["entity_id", "leaf_id"]):
        entity_id, leaf = row["entity_id"], row["leaf_id"]
        if entity_id not in entities or entity_id in seen or leaf not in groups or leaf in children:
            raise ValueError("invalid hierarchy membership")
        seen.add(entity_id)
        members[leaf].append(entity_id)
    if len(seen) != len(entities) or len(entities) != frozen["files"][_ENTITIES]["rows"]:
        raise ValueError("hierarchy membership does not cover frozen entities")
    for group_id, group in groups.items():
        count = (
            sum(groups[child].member_count for child in children[group_id])
            if group_id in children
            else len(members.get(group_id, []))
        )
        if count != group.member_count:
            raise ValueError("invalid hierarchy member count")
    for entity_ids in members.values():
        entity_ids.sort()

    edges = {}
    for row in _rows(root / _EDGES, ["level", "source_id", "target_id", "edge_count"]):
        left, right = row["source_id"], row["target_id"]
        count = row["edge_count"]
        if (
            left >= right
            or (left, right) in edges
            or groups[left].level != groups[right].level
            or groups[left].level != row["level"]
            or type(count) is not int
            or count < 1
        ):
            raise ValueError("invalid hierarchy aggregate edge")
        edges[left, right] = count

    return _Bundle(
        manifest_graph_version,
        version,
        manifest_snapshots,
        groups,
        children,
        members,
        entities,
        edges,
    )


def _snapshot_identities(
    value: Any, *, required: bool
) -> tuple[_SnapshotIdentity, ...] | None:
    if value is None:
        if required:
            raise ValueError("published hierarchy is missing snapshot identities")
        return None
    if not isinstance(value, list) or not value:
        raise ValueError("invalid hierarchy snapshot identities")
    result: list[_SnapshotIdentity] = []
    for row in value:
        if not isinstance(row, dict):
            raise ValueError("invalid hierarchy snapshot identity")
        shard_id = row.get("shard_id")
        snapshot_id = row.get("snapshot_id")
        graph_sha256 = row.get("graph_sha256")
        if (
            not isinstance(shard_id, str)
            or not shard_id
            or not isinstance(snapshot_id, str)
            or not snapshot_id
            or not isinstance(graph_sha256, str)
            or not graph_sha256
        ):
            raise ValueError("invalid hierarchy snapshot identity")
        result.append((shard_id, snapshot_id, graph_sha256))
    if result != sorted(result, key=lambda item: item[0]) or len(result) != len(
        {item[0] for item in result}
    ):
        raise ValueError("hierarchy snapshot identities are not uniquely shard-ordered")
    return tuple(result)


def _rows(path: Path, columns: list[str]) -> Iterator[dict[str, Any]]:
    with pq.ParquetFile(path) as parquet:
        if not set(columns).issubset(parquet.schema_arrow.names):
            raise ValueError("missing hierarchy parquet columns")
        for batch in parquet.iter_batches(batch_size=8192, columns=columns):
            yield from batch.to_pylist()


def _encode_cursor(scope: tuple[str, str | None], position: int) -> str:
    data = json.dumps([*scope, position], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


def _decode_cursor(cursor: str, scope: tuple[str, str | None], total: int) -> int:
    try:
        if not 0 < len(cursor) <= 1024:
            raise ValueError
        data = base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True)
        version, parent, position = json.loads(data)
        if (
            (version, parent) != scope
            or type(position) is not int
            or not 0 < position < total
            or _encode_cursor(scope, position) != cursor
        ):
            raise ValueError
    except (TypeError, ValueError, RecursionError) as error:
        raise InvalidHierarchyCursor("invalid hierarchy cursor") from error
    return position
