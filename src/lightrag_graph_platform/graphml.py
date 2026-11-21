"""Namespace-aware streaming GraphML reader without whole-graph materialization."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from xml.parsers import expat

from lightrag_graph_platform.models import EdgeOccurrence, NodeOccurrence

GRAPHML_NS = "http://graphml.graphdrawing.org/xmlns "


@dataclass
class _Element:
    tag: str
    attrs: dict[str, str]
    text: list[str] = field(default_factory=list)
    children: dict[str, str] = field(default_factory=dict)


def _attribute_values(element: _Element, key_names: dict[str, str]) -> dict[str, str]:
    return {
        key_names.get(key, key): value
        for key, value in element.children.items()
    }


def iter_graphml(
    path: Path, dataset_id: str, shard_id: str
) -> Iterator[NodeOccurrence | EdgeOccurrence]:
    parser = expat.ParserCreate(namespace_separator=" ")
    parser.buffer_text = True
    key_names: dict[str, str] = {}
    stack: list[_Element] = []
    events: list[NodeOccurrence | EdgeOccurrence] = []

    def start(tag: str, attrs: dict[str, str]) -> None:
        element = _Element(tag=tag, attrs=dict(attrs))
        stack.append(element)
        if tag == f"{GRAPHML_NS}graph" and attrs.get("edgedefault") not in (None, "undirected"):
            raise ValueError(f"{path} contains directed relationships")

    def text(data: str) -> None:
        if stack:
            stack[-1].text.append(data)

    def end(tag: str) -> None:
        element = stack.pop()
        if element.tag == f"{GRAPHML_NS}key":
            key_names[element.attrs["id"]] = element.attrs["attr.name"]
        if stack and len(stack) > 1:
            parent = stack[-1]
            if parent.tag == f"{GRAPHML_NS}data":
                parent.text.extend(element.text)
            elif element.tag == f"{GRAPHML_NS}data":
                parent.children[element.attrs["key"]] = "".join(element.text)
        if element.tag not in (f"{GRAPHML_NS}node", f"{GRAPHML_NS}edge"):
            return
        values = _attribute_values(element, key_names)
        if element.tag == f"{GRAPHML_NS}node":
            source_id = values.get("entity_id") or element.attrs.get("id")
            if not source_id:
                raise ValueError(f"node without ID in {path}")
            name = values.get("id") or source_id
            events.append(
                NodeOccurrence(
                    dataset_id=dataset_id,
                    shard_id=shard_id,
                    source_id=source_id,
                    name=name,
                    entity_type=values.get("entity_type", ""),
                    description=values.get("description", ""),
                    source_chunk_ids=_split_values(values.get("source_id", "")),
                    file_paths=_split_values(values.get("file_path", "")),
                    created_at=_integer_or_none(values.get("created_at")),
                )
            )
        else:
            source_id = values.get("source") or element.attrs.get("source")
            target_id = values.get("target") or element.attrs.get("target")
            if not source_id or not target_id:
                raise ValueError(f"edge without endpoints in {path}")
            events.append(
                EdgeOccurrence(
                    dataset_id=dataset_id,
                    shard_id=shard_id,
                    source_id=source_id,
                    target_id=target_id,
                    description=values.get("description", ""),
                    keywords=values.get("keywords", ""),
                    weight=_float_or_none(values.get("weight")),
                    source_chunk_ids=_split_values(values.get("source_id", "")),
                    file_paths=_split_values(values.get("file_path", "")),
                    created_at=_integer_or_none(values.get("created_at")),
                )
            )

    parser.StartElementHandler = start
    parser.EndElementHandler = end
    parser.CharacterDataHandler = text
    with path.open("rb") as stream:
        while block := stream.read(1024 * 1024):
            parser.Parse(block, False)
            if events:
                yield from events
                events.clear()
        parser.Parse(b"", True)
    if events:
        yield from events


def _split_values(value: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in value.split("<SEP>") if item.strip())


def _integer_or_none(value: str | None) -> int | None:
    if not value:
        return None
    try:
        return int(value)
    except ValueError:
        return None


def _float_or_none(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return float(value)
    except ValueError:
        return None

