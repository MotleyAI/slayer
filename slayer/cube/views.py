"""Cube views as composite datasets over the datasets their cubes imported as (``importers/cube-import``)."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, TypeVar

from pydantic import BaseModel, Field

from slayer.core.enums import RelationshipCardinality
from slayer.core.format import NumberFormat
from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.core.syntax import DottedRef, Ref, parse_expr, respell_references
from slayer.cube.models import CubeCube, CubeMeasure, CubeView, CubeViewCubeRef, CubeViewDimension
from slayer.cube.refs import translate_cube_refs
from slayer.cube.report import CubeConversionIssue, CubeConversionReport, CubeIssueCategory, Severity

#: A view measure's Cube type → its aggregation; the expression types take the measure's SQL as it is.
_AGGREGATIONS = {"sum": "sum", "avg": "avg", "min": "min", "max": "max", "count_distinct": "count_distinct",
                 "count": "count"}
_EXPRESSION_TYPES = ("number", "string", "time", "boolean")
_TO_MANY = (RelationshipCardinality.ONE_TO_MANY, RelationshipCardinality.MANY_TO_MANY)
FormatMapper = Callable[..., NumberFormat | None]
_Defined = TypeVar("_Defined", CubeMeasure, CubeViewDimension)


class _Dropped(Exception):
    """The view does not import; its issue is already reported."""


class _Member(BaseModel):
    """A composite member being built: the dataset it reads, its parent, binding and exposure."""

    alias: str
    dataset: str
    parent: str | None = None
    on: dict[str, Any] = Field(default_factory=dict)
    cardinality: str | None = None
    fields: list[str] = Field(default_factory=list)
    metrics: list[str] = Field(default_factory=list)
    #: Reached over a to-many join: its fields are no fields of the composite.
    to_many: bool = False

    def entry(self) -> dict[str, Any]:
        out: dict[str, Any] = {"dataset": self.dataset}
        if self.alias != self.dataset:
            out["alias"] = self.alias
        if self.on:
            out["on"] = dict(self.on)
        if self.parent is not None:
            out["from"] = self.parent
        if self.cardinality is not None:
            out["cardinality"] = self.cardinality
        out.update(fields=list(self.fields), metrics=list(self.metrics))
        return out


def _view_name_read(node: Any) -> str | None:
    """The view name a reference reads: a bare name, or ``CUBE.<name>``."""
    if isinstance(node, Ref):
        return node.name
    if isinstance(node, DottedRef) and len(node.parts) == 2 and node.parts[0] == "CUBE":
        return node.parts[1]
    return None


class _Names:
    def __init__(self) -> None:
        self.used: set[str] = set()

    def take(self, base: str, suffix: str) -> str:
        name = base
        while name in self.used:
            name += suffix
        self.used.add(name)
        return name


class ViewConversion:
    """One view as a composite: a ``base`` one over a single root cube, a ``shared`` one over several root cubes or
    over shared view dimensions."""

    def __init__(self, view: CubeView, *, datasets: Mapping[str, SlayerDataset], cubes: Mapping[str, CubeCube],
                 metric_names: Mapping[str, Mapping[str, str]], data_source: str, report: CubeConversionReport,
                 map_format: FormatMapper) -> None:
        self.view = view
        self.datasets = datasets
        self.cubes = cubes
        self.metric_names = metric_names
        self.data_source = data_source
        self.report = report
        self.map_format = map_format
        self.members: dict[str, _Member] = {}
        self.by_path: dict[tuple[str, ...], str] = {}
        #: The join path each member a path made was made for.
        self.paths: dict[str, tuple[str, ...]] = {}
        self.shared: list[dict[str, Any]] = []
        self.names = _Names()
        self.fields: list[dict[str, Any]] = []
        self.metrics: list[dict[str, Any]] = []
        #: Each view name → the reference it reads.
        self.references: dict[str, str] = {}
        #: ``(cube or entry alias, cube member)`` → its view name.
        self.view_names: dict[tuple[str, str], str] = {}
        self.base: _Member | None = None

    # -- issues ----------------------------------------------------------------------------------------------
    def issue(self, category: CubeIssueCategory, message: str, *, member: str | None = None,
              severity: Severity = "warning") -> None:
        self.report.add(CubeConversionIssue(category=category, severity=severity, view=self.view.name, member=member,
                                            message=message))

    def drop(self, category: CubeIssueCategory, message: str, *, member: str | None = None) -> _Dropped:
        self.issue(category, f"{message}; view dropped.", member=member)
        return _Dropped()

    # -- the whole ---------------------------------------------------------------------------------------------
    def run(self) -> SlayerDataset | None:
        view = self.view
        if not view.cubes:
            self.issue(CubeIssueCategory.AMBIGUOUS_VIEW_ROOT, "View has no cubes; skipped.")
            return None
        roots = list(dict.fromkeys(ref.join_path.split(".")[0] for ref in view.cubes))
        missing = [r for r in roots if r not in self.datasets or r not in self.cubes]
        if missing:
            self.issue(CubeIssueCategory.AMBIGUOUS_VIEW_ROOT,
                       f"View root cube '{missing[0]}' was not emitted; view dropped.", member=missing[0])
            return None
        meta: dict[str, Any] = {"cube_kind": "view"}
        if view.folders:
            meta["cube_unmapped"] = {"folders": view.folders}
            self.issue(CubeIssueCategory.FOLDERS_UNMAPPED, "Folders have no SLayer hierarchy; stashed in meta.",
                       severity="info")
        if view.access_policy:
            self.issue(CubeIssueCategory.VIEW_ACCESS_POLICY, "The view's access_policy is not converted.",
                       member="access_policy")
        try:
            if any(d.shared for d in view.dimensions):
                composite = self.by_shared_dimensions()
            elif len(roots) > 1:
                composite = self.by_roots(roots)
            else:
                composite = self.by_base(roots[0])
        except _Dropped:
            return None
        self.own_dimensions()
        self.own_measures()
        filters = self.default_filters()
        try:
            return SlayerDataset.model_validate({
                "name": view.name, "data_source": self.data_source, "hidden": not view.public,
                "description": view.description, "meta": meta, "composite": composite,
                "fields": self.fields, "metrics": self.metrics, "filters": filters})
        except Exception as exc:  # noqa: BLE001 — reported while the rest of the import goes on
            self.issue(CubeIssueCategory.PARSE_ERROR, f"Could not build the composite: {exc}", severity="error")
            return None

    # -- row definitions ---------------------------------------------------------------------------------------
    def by_base(self, root: str) -> dict[str, Any]:
        self.base = _Member(alias=root, dataset=root)
        self.names.used.add(root)
        for ref in self.view.cubes:
            path = ref.join_path.split(".")
            if len(path) > 1:
                alias = self.member_on_path(root, path[1:], entry_alias=ref.alias)
                self.include(ref, alias=alias, cube=self.members[alias].dataset)
            else:
                self.include(ref, alias=root, cube=root)
        base: dict[str, Any] = {"dataset": root, "fields": self.base.fields, "metrics": self.base.metrics}
        return {"base": base, "members": [m.entry() for m in self.members.values()]}

    def member_on_path(self, root: str, hops: list[str], *, entry_alias: str | None) -> str:
        """The member the hops from ``root`` reach, each hop a member of its own; the last one under ``entry_alias``
        when it is given."""
        parent, dataset, to_many = root, self.datasets[root], False
        for depth, hop in enumerate(hops):
            path = tuple(hops[:depth + 1])
            relationship = self.relationship(dataset, hop)
            to_many = to_many or relationship.cardinality in _TO_MANY
            given = entry_alias if depth == len(hops) - 1 else None
            alias = self.hop_alias(path, relationship=relationship, parent=parent, given=given)
            if alias not in self.members:
                self.add_hop(alias, path=path, relationship=relationship, parent=None if parent == root else parent,
                             to_many=to_many)
            self.by_path.setdefault(path, alias)
            parent, dataset = alias, self.datasets[relationship.to]
        return parent

    def hop_alias(self, path: tuple[str, ...], *, relationship: DatasetRelationship, parent: str,
                  given: str | None) -> str:
        """The alias of the member ``path`` reaches: ``given``, suffixed when another path holds it, else the path's."""
        if given:
            taken = given in self.members and self.paths.get(given) != path
            return self.fresh_alias(given, parent=parent, keep=True) if taken else given
        return self.by_path.get(path) or self.fresh_alias(relationship.name or relationship.to, parent=parent)

    def add_hop(self, alias: str, *, path: tuple[str, ...], relationship: DatasetRelationship, parent: str | None,
                to_many: bool) -> None:
        self.paths[alias] = path
        self.members[alias] = _Member(
            alias=alias, dataset=relationship.to, parent=parent, on=dict(relationship.column_pairs), to_many=to_many,
            cardinality=relationship.cardinality.value if relationship.cardinality is not None else None)
        self.names.used.add(alias)

    def fresh_alias(self, name: str, *, parent: str, keep: bool = False) -> str:
        """``name`` for a member a new join path reaches; another path's member keeps its own, and an alias the view
        gives (``keep``) only gets a suffix."""
        if name not in self.members:
            return name
        return self.names.take(name if keep else f"{parent}_{name}", "_")

    def relationship(self, dataset: SlayerDataset, hop: str) -> DatasetRelationship:
        found = next((r for r in dataset.relationships if (r.name or r.to) == hop), None)
        if found is not None and found.to in self.datasets:
            return found
        if hop not in self.cubes or hop not in self.datasets:
            raise self.drop(CubeIssueCategory.DISCONNECTED_VIEW, f"View member cube '{hop}' was not imported",
                            member=hop)
        raise self.drop(CubeIssueCategory.DISCONNECTED_VIEW, f"'{hop}' is not joined to '{dataset.name}'", member=hop)

    def by_roots(self, roots: list[str]) -> dict[str, Any]:
        """Roots another root joins as shared relationships; the rest as members, each bound by its own joins."""
        joined = [r for r in roots if any(rel.to == r and rel.cardinality not in _TO_MANY for other in roots
                                          if other != r for rel in self.datasets[other].relationships)]
        for target in joined:
            self.shared.append({"name": target, "to": target})
            self.names.used.add(target)
        for ref in self.view.cubes:
            path = ref.join_path.split(".")
            if len(path) > 1:
                self.issue(CubeIssueCategory.DISCONNECTED_VIEW,
                           f"'{ref.join_path}' joins below a root of a view over several cubes; skipped.",
                           member=ref.join_path)
                continue
            cube = path[0]
            if cube in joined:
                self.include(ref, alias=None, cube=cube, through=cube)
                continue
            alias = ref.alias or cube
            if alias not in self.members:
                self.members[alias] = _Member(alias=alias, dataset=cube, on=self.root_bindings(cube, joined))
                self.names.used.add(alias)
            self.include(ref, alias=alias, cube=cube)
        return {"shared": self.shared, "members": [m.entry() for m in self.members.values()]}

    def root_bindings(self, cube: str, targets: list[str]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for target in targets:
            relationship = next((r for r in self.datasets[cube].relationships if r.to == target), None)
            if relationship is not None:
                columns = list(relationship.from_columns)
                out[target] = columns[0] if len(columns) == 1 else columns
        return out

    def by_shared_dimensions(self) -> dict[str, Any]:
        dimensions = [d for d in self.view.dimensions if d.shared]
        for dimension in dimensions:
            self.add_shared_dimension(dimension)
        for ref in self.view.cubes:
            path = ref.join_path.split(".")
            if len(path) > 1:
                self.issue(CubeIssueCategory.DISCONNECTED_VIEW,
                           f"'{ref.join_path}' joins below a root of a view over shared dimensions; skipped.",
                           member=ref.join_path)
                continue
            cube = path[0]
            alias = ref.alias or cube
            on = {d.name: self.remapped(ref, cube=cube, dimension=d)
                  for d in dimensions if d.name in ref.dimension_remap}
            self.bind_member(alias, cube=cube, on=on)
            self.include(ref, alias=alias, cube=cube)
        return {"shared": self.shared, "members": [m.entry() for m in self.members.values()]}

    def add_shared_dimension(self, dimension: CubeViewDimension) -> None:
        entry: dict[str, Any] = {"name": dimension.name}
        if dimension.type == "time":
            entry["time"] = True
        if dimension.description is not None:
            entry["description"] = dimension.description
        self.shared.append(entry)
        self.names.used.add(dimension.name)
        self.references[dimension.name] = dimension.name

    def bind_member(self, alias: str, *, cube: str, on: dict[str, Any]) -> None:
        """Member ``alias`` of ``cube``, bound by ``on``; a repeated alias keeps its bindings and must agree with them."""
        member = self.members.setdefault(alias, _Member(alias=alias, dataset=cube))
        if member.dataset != cube:
            raise self.drop(CubeIssueCategory.DISCONNECTED_VIEW,
                            f"Member '{alias}' reads both '{member.dataset}' and '{cube}'", member=alias)
        for key, value in on.items():
            if member.on.setdefault(key, value) != value:
                raise self.drop(CubeIssueCategory.DISCONNECTED_VIEW,
                                f"Member '{alias}' binds '{key}' to both '{member.on[key]}' and '{value}'",
                                member=alias)
        self.names.used.add(alias)

    def remapped(self, ref: CubeViewCubeRef, *, cube: str, dimension: CubeViewDimension) -> str:
        """What ``ref``'s member binds ``dimension`` to: its own field, a path through a join, or, for a time
        dimension reached through a join, the field the join is keyed on."""
        target = ref.dimension_remap[dimension.name]
        parts = target.split(".")
        time = dimension.type == "time"
        found = self.remap_target(cube, path=parts[1:], time=time) if parts[0] in (cube, ref.alias) else None
        if found is not None:
            return found
        category = CubeIssueCategory.VIEW_TIME_REMAP if time else CubeIssueCategory.DISCONNECTED_VIEW
        raise self.drop(category, f"'{dimension.name}' is remapped to '{target}', which is neither a dimension of "
                                  f"'{cube}'{' of type time' if time else ''} nor the key of a join to one",
                        member=cube)

    def remap_target(self, cube: str, *, path: list[str], time: bool) -> str | None:
        """What ``path`` past ``cube`` binds to: a field of ``cube``, a path through one of its joins, or (time) the
        join's key."""
        if len(path) == 1:
            return self.field_of(cube, path[0], time=time)
        if len(path) != 2:
            return None
        relationship = next((r for r in self.datasets[cube].relationships if (r.name or r.to) == path[0]), None)
        field = self.field_of(relationship.to, path[1], time=time) if relationship is not None else None
        if relationship is None or field is None:
            return None
        if not time:
            return f"{relationship.name or relationship.to}.{field}"
        if list(relationship.to_columns) == [field] and len(relationship.from_columns) == 1:
            return relationship.from_columns[0]
        return None

    def field_of(self, cube: str, dimension: str, *, time: bool) -> str | None:
        declared = next((d for d in self.cubes[cube].dimensions if d.name == dimension), None)
        if declared is None or (time and declared.type != "time"):
            return None
        field = self.datasets[cube].get_field(dimension)
        return field.name if field is not None else None

    # -- exposure ----------------------------------------------------------------------------------------------
    def include(self, ref: CubeViewCubeRef, *, alias: str | None, cube: str, through: str | None = None) -> None:
        """``ref``'s members exposed on ``alias`` (a shared relationship's target ``through`` instead), each named on
        the view as Cube names it."""
        cube_def = self.cubes.get(cube)
        dataset = self.datasets.get(cube)
        if cube_def is None or dataset is None:
            raise self.drop(CubeIssueCategory.DISCONNECTED_VIEW, f"View member cube '{cube}' was not imported",
                            member=cube)
        prefix = f"{ref.alias or cube}_" if ref.prefix else ""
        qualifier = ref.alias or cube
        member = self.member(alias)
        for name, override in self.selected(cube_def, ref):
            field = dataset.get_field(name)
            emitted = self.metric_names.get(cube, {}).get(name)
            if field is not None and any(d.name == name for d in cube_def.dimensions):
                exposed = self.expose_field(name, column=field.name, cube=cube, alias=alias, through=through,
                                            member=member, view_name=override.get("alias") or f"{prefix}{name}",
                                            override=override)
            elif emitted is not None:
                exposed = self.expose_metric(name, emitted=emitted, cube=cube, alias=alias, through=through,
                                             member=member, view_name=override.get("alias") or f"{prefix}{name}",
                                             override=override)
            else:
                continue
            if exposed is None:
                continue
            view_name, target = exposed
            self.references[view_name] = target
            self.view_names.setdefault((qualifier, name), view_name)
            self.view_names.setdefault((cube, name), view_name)

    def expose_field(self, name: str, *, column: str, cube: str, alias: str | None, through: str | None,
                     member: _Member | None, view_name: str, override: Mapping[str, Any]) -> tuple[str, str] | None:
        """Cube dimension ``name`` (field ``column``) as a view field; its view name and target, ``None`` if not
        one."""
        target = f"{through or alias}.{column}"
        if member is not None and column not in member.fields:
            member.fields.append(column)
        if member is not None and member.to_many:
            self.issue(CubeIssueCategory.LOSSY_MAPPING,
                       f"'{name}' of '{cube}', reached over a to-many join, is read as "
                       f"{self.view.name}.{alias}.{column}, not as a field of the view.",
                       member=name, severity="info")
            return None
        taken = self.names.take(view_name, "_col")
        self.fields.append({"name": taken, "expression": target, **self.overrides(override, cube, name)})
        return taken, target

    def expose_metric(self, name: str, *, emitted: str, cube: str, alias: str | None, through: str | None,
                      member: _Member | None, view_name: str, override: Mapping[str, Any]) -> tuple[str, str] | None:
        """Cube measure ``name`` (metric ``emitted``) as a view metric; its view name and target, ``None`` if not
        one."""
        if through is not None:
            self.issue(CubeIssueCategory.COMPLEX_MEASURE,
                       f"Measure '{name}' of '{cube}', a cube the view's facts share, is not on the view.",
                       member=name, severity="info")
            return None
        target = f"{alias}.{emitted}"
        if member is not None and emitted not in member.metrics:
            member.metrics.append(emitted)
        taken = self.names.take(view_name, "_measure")
        self.metrics.append({"name": taken, "expression": target, **self.overrides(override, cube, name)})
        return taken, target

    def member(self, alias: str | None) -> _Member | None:
        if alias is None:
            return None
        if self.base is not None and alias == self.base.alias:
            return self.base
        return self.members.get(alias)

    def selected(self, cube: CubeCube, ref: CubeViewCubeRef) -> list[tuple[str, dict[str, Any]]]:
        """The cube members ``ref`` includes, with each one's per-member overrides."""
        dims = [d.name for d in cube.dimensions if d.type not in ("geo", "switch") and not d.sub_query]
        offered = dims + [m.name for m in cube.measures]
        exclude = set(ref.excludes or [])
        if ref.includes in (None, "*"):
            private = {d.name for d in cube.dimensions if not d.public} | {m.name for m in cube.measures if not m.public}
            return [(n, {}) for n in offered if n not in exclude and n not in private]
        return self.listed(ref.includes or [], offered=offered, exclude=exclude)

    def listed(self, includes: list[str | dict[str, Any]] | str, *, offered: list[str], exclude: set[str]) -> list[tuple[str, dict[str, Any]]]:
        """The members an include list names, offered and not excluded, with each one's overrides."""
        out: list[tuple[str, dict[str, Any]]] = []
        for entry in includes:
            name = entry.get("name") if isinstance(entry, dict) else entry
            if not isinstance(name, str) or not name:
                self.issue(CubeIssueCategory.PARSE_ERROR, f"View include entry {entry!r} has no valid 'name'; skipped.")
                continue
            if name not in exclude and name in offered:
                out.append((name, dict(entry) if isinstance(entry, dict) else {}))
        return out

    def overrides(self, override: Mapping[str, Any], cube: str, member: str) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if override.get("title") is not None:
            out["label"] = override["title"]
        if override.get("description") is not None:
            out["description"] = override["description"]
        if override.get("meta") is not None:
            out["meta"] = override["meta"]
        if override.get("format") is not None:
            fmt = self.map_format(override["format"], self.report, cube=cube, member=member)
            if fmt is not None:
                out["format"] = fmt
        return out

    # -- the view's own definitions ----------------------------------------------------------------------------
    def expression(self, sql: str, *, member: str) -> str | None:
        """Cube SQL over the view's names as a Mode B expression over what those names read; ``None`` (reported)
        when it reads another name or does not parse."""
        unknown: list[str] = []

        def respell(node: Any) -> Any:
            name = _view_name_read(node)
            if name is None:
                return None
            if name not in self.references:
                unknown.append(name)
                return None
            return parse_expr(self.references[name])
        try:
            text = respell_references(translate_cube_refs(sql, mode="dsl"), respell=respell)
        except ValueError as exc:
            self.issue(CubeIssueCategory.COMPLEX_SQL, f"'{member}' does not parse as an expression ({exc}); skipped.",
                       member=member)
            return None
        if unknown:
            self.issue(CubeIssueCategory.COMPLEX_SQL,
                       f"'{member}' reads {', '.join(sorted(set(unknown)))}, not a name of the view; skipped.",
                       member=member)
            return None
        return text

    def in_dependency_order(self, defined: list[_Defined]) -> list[_Defined]:
        """Each definition after the ones of ``defined`` it reads; the rest, a cycle among them, as declared."""
        pending = list(defined)
        ordered: list[_Defined] = []
        while pending:
            waiting = {d.name for d in pending}
            ready = [d for d in pending if not self.names_read(d.sql or "") & waiting]
            if not ready:
                break
            ordered += ready
            pending = [d for d in pending if d not in ready]
        return ordered + pending

    def own_dimensions(self) -> None:
        for dimension in self.in_dependency_order([d for d in self.view.dimensions if not d.shared]):
            text = self.expression(dimension.sql or dimension.name, member=dimension.name)
            if text is None:
                continue
            name = self.names.take(dimension.name, "_col")
            self.fields.append({"name": name, "expression": text, **self.overrides(
                {"title": dimension.title, "description": dimension.description, "meta": dimension.meta,
                 "format": dimension.format}, self.view.name, dimension.name)})
            self.references[name] = f"({text})"
            self.view_names.setdefault((self.view.name, dimension.name), name)

    def own_measures(self) -> None:
        for measure in self.in_dependency_order(list(self.view.measures)):
            text = self.measure_expression(measure)
            if text is None:
                continue
            name = self.names.take(measure.name, "_measure")
            self.metrics.append({"name": name, "expression": text, **self.overrides(
                {"title": measure.title, "description": measure.description, "meta": measure.meta,
                 "format": measure.format}, self.view.name, measure.name)})
            self.references[name] = name

    @staticmethod
    def names_read(sql: str) -> set[str]:
        names: set[str] = set()

        def collect(node: Any) -> Any:
            name = _view_name_read(node)
            if name is not None:
                names.add(name)
            return None
        try:
            respell_references(translate_cube_refs(sql, mode="dsl"), respell=collect)
        except ValueError:
            return set()
        return names

    def measure_expression(self, measure: CubeMeasure) -> str | None:
        if measure.multi_stage:
            self.issue(CubeIssueCategory.VIEW_MULTI_STAGE_MEASURE,
                       f"View measure '{measure.name}' is multi_stage; not converted.", member=measure.name)
            return None
        if measure.sql is None or measure.filters or measure.rolling_window or (
                measure.type not in _EXPRESSION_TYPES and measure.type not in _AGGREGATIONS):
            self.issue(CubeIssueCategory.COMPLEX_MEASURE,
                       f"View measure '{measure.name}' of type '{measure.type}' is not converted.", member=measure.name)
            return None
        text = self.expression(measure.sql, member=measure.name)
        if text is None or measure.type in _EXPRESSION_TYPES:
            return text
        return f"{_AGGREGATIONS[measure.type]}({text})"

    def default_filters(self) -> list[str]:
        out: list[str] = []
        for entry in self.view.default_filters or []:
            member = entry.get("member", "")
            if entry.get("unless"):
                self.issue(CubeIssueCategory.VIEW_DEFAULT_FILTER_UNLESS,
                           f"Default filter on '{member}' carries 'unless'; not converted.", member=member)
                continue
            column = self.filtered(member)
            values = entry.get("values") or []
            operator = entry.get("operator")
            if column is None:
                self.issue(CubeIssueCategory.DISCONNECTED_VIEW,
                           f"Default filter on '{member}' reads no name of the view; dropped.", member=member)
            elif operator == "equals" and len(values) == 1:
                out.append(f"{column} = {_string_literal(values[0])}")
            elif operator in ("equals", "in") and values:
                out.append(f"{column} IN ({', '.join(_string_literal(v) for v in values)})")
            else:
                self.issue(CubeIssueCategory.UNSUPPORTED_DEFAULT_FILTER,
                           f"default_filter operator '{operator}' on '{member}' not mapped; dropped.", member=member,
                           severity="info")
        return out

    def filtered(self, member: str) -> str | None:
        """The view's name for Cube member path ``member``, else the member's own field through the composite."""
        parts = member.split(".")
        if len(parts) != 2:
            return None
        name = self.view_names.get((parts[0], parts[1]))
        if name is not None:
            return name
        found = self.member(parts[0])
        dataset = self.datasets.get(found.dataset) if found is not None else None
        field = dataset.get_field(parts[1]) if dataset is not None else None
        return f"{parts[0]}.{field.name}" if field is not None else None


def _string_literal(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"
