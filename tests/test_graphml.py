from pathlib import Path

from lightrag_graph_platform.graphml import iter_graphml
from lightrag_graph_platform.models import EdgeOccurrence, NodeOccurrence


def test_streams_typed_multiline_graphml(tmp_path: Path) -> None:
    path = tmp_path / "graph.graphml"
    path.write_text(
        """<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="n0" for="node" attr.name="entity_id" attr.type="string"/>
  <key id="n1" for="node" attr.name="description" attr.type="string"/>
  <key id="e0" for="edge" attr.name="source" attr.type="string"/>
  <key id="e1" for="edge" attr.name="target" attr.type="string"/>
  <graph edgedefault="undirected">
    <node id="A">
      <data key="n0">A</data>
      <data key="n1">first line
second line</data>
    </node>
    <node id="B"/>
    <edge source="A" target="B">
      <data key="e0">A</data>
      <data key="e1">B</data>
    </edge>
  </graph>
</graphml>""",
        encoding="utf-8",
    )
    values = list(iter_graphml(path, "dataset", "00"))
    assert len(values) == 3
    first = values[0]
    assert isinstance(first, NodeOccurrence)
    assert first.source_id == "A"
    assert first.description == "first line\nsecond line"
    edge = values[2]
    assert isinstance(edge, EdgeOccurrence)
    assert (edge.source_id, edge.target_id) == ("A", "B")
