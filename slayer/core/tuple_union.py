"""Generated stages, their unions and the query-local edges between them, shared by the rewrites that turn a concept
query or a composite read into an ordinary query."""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Any

from pydantic import BaseModel

from slayer.core.names import qualified_reference
from slayer.core.query import SetQuery, SlayerQuery


class Names:
    """Generated names, clear of every dataset, concept, list entry and relationship name."""

    def __init__(self, taken: Iterable[str]) -> None:
        self.taken = {n.casefold() for n in taken}

    def fresh(self, base: str) -> str:
        stem = re.sub(r"\W+", "_", base).strip("_").lower() or "x"
        name, n = stem, 1
        while name.casefold() in self.taken:
            n += 1
            name = f"{stem}_{n}"
        self.taken.add(name.casefold())
        return name


class Edge(BaseModel):
    name: str
    source: str
    target: str
    from_columns: list[str]
    to_columns: list[str]
    #: ``None``: a relationship with no multiplicity, read as to-many under ``to_many_handling``.
    cardinality: str | None


class Node(BaseModel):
    """A relation the rewritten query reads: a generated stage or a dataset read directly, and its key columns."""

    name: str
    keys: list[str]


def projection(head: str, columns: list[str]) -> list[dict[str, str]]:
    """Dimensions reading each of ``columns`` from ``head`` under its own name."""
    return [{"field": qualified_reference(head, c), "alias": c} for c in columns]


class TupleUnion:
    """The stages a rewrite generates, and the edges and copies of the paths it walks over them."""

    def __init__(self, *, names: Names) -> None:
        self.names = names
        self.stages: list[SlayerQuery | SetQuery] = []
        self.edges: dict[tuple[Any, ...], Edge] = {}
        #: The relations the path being walked has visited.
        self.visited: set[str] = set()
        self.copies: dict[tuple[str, int], Node] = {}

    def stage(self, base: str, query: dict[str, Any]) -> str:
        name = self.names.fresh(base)
        self.stages.append(SlayerQuery.model_validate({"name": name, **query}))
        return name

    def union(self, base: str, sources: list[str], *, all_rows: bool = False) -> str:
        """The union of ``sources`` (``all_rows``: duplicates kept), or the one source itself."""
        if len(sources) == 1:
            return sources[0]
        name = self.names.fresh(f"u_{base}")
        self.stages.append(SetQuery.model_validate({"name": name, "operation": "union", "all": all_rows,
                                                    "inputs": sources}))
        return name

    def unioned(self, base: str, sources: list[str], columns: list[str], *, all_rows: bool = False) -> Node:
        """One node over ``sources`` (stages of ``columns``): the source itself, else their union wrapped in a stage."""
        if len(sources) == 1:
            return Node(name=sources[0], keys=columns)
        union = self.union(base, sources, all_rows=all_rows)
        query: dict[str, Any] = {"population": union, "dimensions": projection(union, columns)}
        if all_rows:
            query["distinct_dimension_values"] = False
        return Node(name=self.stage(base, query), keys=columns)

    def reach(self, node: Node) -> Node:
        """``node`` as the path being walked reaches it: a copy when the path has visited it already."""
        if node.name not in self.visited:
            self.visited.add(node.name)
            return node
        n = 1
        while (node.name, n) in self.copies and self.copies[(node.name, n)].name in self.visited:
            n += 1
        if (node.name, n) not in self.copies:
            name = self.stage(f"{node.name}_again", {"population": node.name,
                                                     "dimensions": projection(node.name, node.keys)})
            self.copies[(node.name, n)] = Node(name=name, keys=node.keys)
        copy = self.copies[(node.name, n)]
        self.visited.add(copy.name)
        return copy

    def edge(self, source: Node, target: Node, *, from_columns: list[str], to_columns: list[str],
             cardinality: str | None) -> Edge:
        key = (source.name, target.name, tuple(from_columns), tuple(to_columns))
        if key not in self.edges:
            self.edges[key] = Edge(name=self.names.fresh("e"), source=source.name, target=target.name,
                                   from_columns=from_columns, to_columns=to_columns, cardinality=cardinality)
        return self.edges[key]
