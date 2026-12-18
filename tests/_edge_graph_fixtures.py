"""Dataset graphs built from bare ``(source, target, edge_name)`` edge tuples, for route-search unit tests."""

from __future__ import annotations

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.source_names import ossie_spelling


def edge_graph(
    *, nodes: set[str], edges: list[tuple[str, str, str | None]],
) -> dict[str, SlayerDataset]:
    """One dataset per node; each edge is an unannotated relationship declared on its source."""
    joins: dict[str, list[DatasetRelationship]] = {n: [] for n in nodes}
    for source, target, name in edges:
        joins[source].append(DatasetRelationship(to=target, from_columns=["x_id"], to_columns=["id"], name=name))
    return {
        n: SlayerDataset(
            name=n, data_source="ds", source=ossie_spelling(n, read=None),
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="x_id", datatype=DataType.INTEGER),
            ], primary_key=['id'],
            relationships=joins[n],
        )
        for n in sorted(nodes)
    }
