"""A resolved LookML project's models, mapped to one datasource, as the SLayer datasets they import as."""

from __future__ import annotations

from collections import Counter
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from slayer.core.models import SlayerDataset
from slayer.core.names import name_taken
from slayer.database.client import SqlClient
from slayer.importers.column_types import LiveDatasource
from slayer.importers.physical import UndecidableIdentifierCaseError
from slayer.lookml.explores import ExplorePlan, ExplorePlanner
from slayer.lookml.expressions import Folder
from slayer.lookml.liquid import Templated, default_value
from slayer.lookml.models import LookmlModel
from slayer.lookml.report import LookmlImportReport
from slayer.lookml.views import Context, DerivedSource, Name, ViewBuild
from slayer.sql.dialects import SqlDialect, dialect_for_ds_type


class DerivedPlan(BaseModel):
    """A native derived table: its dataset, query and the composite the query reads."""

    model: str
    view: str
    dataset: str
    source: DerivedSource
    explore: str
    population: str
    description: str | None = None


class LookmlPlan(BaseModel):
    """What one datasource's import saves: view datasets first, then composites and derived tables in turn."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    data_source: str
    views: list[SlayerDataset] = Field(default_factory=list)
    explores: list[ExplorePlan] = Field(default_factory=list)
    derived: list[DerivedPlan] = Field(default_factory=list)
    names: dict[str, dict[str, Name]] = Field(default_factory=dict)
    report: LookmlImportReport = Field(default_factory=LookmlImportReport)

    def explore(self, name: str) -> ExplorePlan | None:
        return next((e for e in self.explores if e.name == name), None)


class _Names:
    """One datasource's dataset names, handed out in the project's resolved order."""

    def __init__(self, report: LookmlImportReport) -> None:
        self.used: list[str] = []
        self.report = report

    def take(self, wanted: str, **where: Any) -> str:
        name, n = wanted, 2
        while name_taken(name, self.used):
            name, n = f"{wanted}_{n}", n + 1
        if name != wanted:
            holder = next(u for u in self.used if u.casefold() == wanted.casefold())
            self.report.add("info", "names", f"{wanted!r} is already the name of {holder!r}, so it imports as "
                            f"{name!r}.", **where)
        self.used.append(name)
        return name


class LookmlConverter:
    """``models``, all on one datasource, as datasets and composites; ``convert`` is pure once metadata is read."""

    def __init__(self, models: list[LookmlModel], *, data_source: str, db_type: str | None,
                 offline_reason: str | None) -> None:
        self.models = models
        self.data_source = data_source
        self.dialect: SqlDialect | None = dialect_for_ds_type(db_type) if db_type else None
        self.live = LiveDatasource(offline_reason=offline_reason, data_source=data_source, db_type=db_type,
                                   dialect=self.dialect.sqlglot_name if self.dialect else None)

    async def collect_metadata(self, *, client: SqlClient) -> None:
        """Read each source and probe conversion asks for; ``convert`` then reads no database."""
        if self.dialect is None:
            self.dialect = dialect_for_ds_type(client.datasource.type)
            self.live.dialect = self.dialect.sqlglot_name
        await self.live.collect(client=client, convert=self.convert)

    def convert(self) -> LookmlPlan:
        report = LookmlImportReport()
        plan = LookmlPlan(data_source=self.data_source, report=report)
        names = _Names(report)
        folder = Folder(self.dialect)
        variables = self._variables(report)
        explore_counts = Counter(e.name for m in self.models for e in m.explores)
        view_names: dict[str, str] = {}
        produced: dict[str, tuple[str, SlayerDataset]] = {}
        model_builds: list[tuple[LookmlModel, dict[str, ViewBuild]]] = []
        for model in self.models:
            ctx = Context(model=model, data_source=self.data_source, dialect=self.dialect, live=self.live,
                          report=report, folder=folder, templated=lambda own, view, name, m=model:
                          _templated(m, own, view, name, variables=variables), table_of=lambda _view: None)
            builds = {v.name: ViewBuild(v, ctx=ctx, dataset_name="") for v in model.views}
            for build in builds.values():
                if build.view.name not in view_names:
                    view_names[build.view.name] = names.take(f"{build.view.name}_view", model=model.name,
                                                             view=build.view.name)
                build.dataset_name = view_names[build.view.name]
            ctx.table_of = lambda view, b=builds: _table_of(b, view)
            for build in builds.values():
                build.prepare()
            model_builds.append((model, builds))
        for model, builds in model_builds:
            for explore in model.explores:
                wanted = f"{model.name}_{explore.name}" if explore_counts[explore.name] > 1 else explore.name
                if wanted != explore.name:
                    report.add("info", "names", f"Explore {explore.name!r} is declared by several models, so model "
                               f"{model.name!r}'s imports as {wanted!r}.", model=model.name, explore=explore.name)
                name = names.take(wanted, model=model.name, explore=explore.name)
                planner = ExplorePlanner(explore, model=model.name, name=name, views=builds, report=report,
                                         templated=lambda own, view, local, m=model:
                                         _templated(m, own, view, local, variables=variables))
                found = planner.plan()
                if found is not None:
                    plan.explores.append(found)
        for model, builds in model_builds:
            plan.names.update({b.dataset_name: dict(b.names) for b in builds.values()})
            for build in builds.values():
                dataset = build.finish()
                if dataset is None:
                    continue
                first = produced.get(build.view.name)
                if first is None:
                    produced[build.view.name] = (model.name, dataset)
                    plan.views.append(dataset)
                elif first[1] != dataset:
                    report.add("info", "views", f"View {build.view.name!r} reads differently in models "
                               f"{first[0]!r} and {model.name!r}; model {first[0]!r}'s imports.", model=model.name,
                               view=build.view.name)
            self._derived(model, builds, plan=plan, names=names)
        if folder.undecidable:
            raise UndecidableIdentifierCaseError(folder.undecidable)
        return plan

    def _variables(self, report: LookmlImportReport) -> dict[tuple[str, str], str]:
        """Each parameter's and filter field's variable: its name, view-prefixed when two views declare it."""
        owners: dict[str, list[str]] = {}
        for model in self.models:
            for view in model.views:
                for key in ("parameters", "filter_fields"):
                    for entry in view.named(key):
                        owners.setdefault(entry["name"], [])
                        if view.name not in owners[entry["name"]]:
                            owners[entry["name"]].append(view.name)
        out: dict[tuple[str, str], str] = {}
        for name, views in owners.items():
            for view in views:
                out[(view, name)] = name if len(views) == 1 else f"{view}_{name}"
                if len(views) > 1:
                    report.add("info", "variables", f"Parameter {name!r} of view {view!r} is the variable "
                               f"{view}_{name}, as {', '.join(v for v in views if v != view)} declares {name!r} too.",
                               view=view, field=name)
        return out

    def _derived(self, model: LookmlModel, builds: dict[str, ViewBuild], *, plan: LookmlPlan, names: _Names) -> None:
        sources = {name: b for name, b in builds.items() if b.derived is not None and not b.dropped}
        explores = {e.explore: e for e in plan.explores if e.model == model.name}

        def needs(view: str) -> list[str]:
            """The views derived table ``view``'s query reads: its columns' and filters' joins, their joins, and what
            its explore always applies."""
            derived = sources[view].derived
            source = explores.get(derived.explore) if derived is not None else None
            if source is None or derived is None:
                return []
            wanted = {f.rpartition(".")[0] for _, f in derived.columns} | \
                {str(p.get("field", "")).rpartition(".")[0] for p in derived.filters}
            wanted |= set(source.always) | {a for _, reads in source.filters for a in reads}
            reached: set[str] = set()
            while wanted - reached:
                alias = (wanted - reached).pop()
                reached.add(alias)
                member = source.member(alias)
                if member is not None:
                    wanted |= set(member.reads)
            return [m.view for m in source.members if m.alias in reached]

        def depends(view: str, target: str, stack: frozenset[str] = frozenset()) -> bool:
            """Whether view ``view`` is ``target``, or a derived table whose query reads it."""
            if view == target or view in stack:
                return view == target or view in stack
            return view in sources and any(depends(v, target, stack | {view}) for v in needs(view))

        for view, build in sources.items():
            derived = build.derived
            assert derived is not None
            explore = explores.get(derived.explore)
            reason = derived.refused or (None if explore is not None else
                                         f"its explore_source {derived.explore!r} did not import")
            population = explore.name if explore is not None else ""
            if reason is None and explore is not None:
                gone = {m.alias for m in explore.members if depends(m.view, view)}
                if gone & set(explore.always):
                    reason = f"explore {explore.explore!r} lists {', '.join(sorted(gone & set(explore.always)))} " \
                             f"under always_join, so Looker's own query for it would need it"
                elif any(set(reads) & gone for _, reads in explore.filters):
                    reason = f"explore {explore.explore!r}'s sql_always_where reads it, so Looker's own query for " \
                             f"it would need it"
                elif gone:
                    hidden = explore.without(gone).model_copy(update={
                        "name": names.take(f"{explore.name}_for_{view}", model=model.name, view=view),
                        "hidden": True})
                    plan.explores.append(hidden)
                    population = hidden.name
            if reason is not None:
                build.report("dropped", "view_dropped", f"View {view!r} was not imported: {reason}.", kind="view",
                             entry={"name": view, "derived_table": build.view.get("derived_table")})
                continue
            plan.derived.append(DerivedPlan(model=model.name, view=view, dataset=build.dataset_name, source=derived,
                                            explore=derived.explore, population=population,
                                            description=build.view.get("description")))


def _table_of(builds: dict[str, ViewBuild], name: str) -> str | None:
    """What ``${name.SQL_TABLE_NAME}`` reads: the view's table, or its query in parentheses."""
    build = builds.get(name)
    if build is None:
        return None
    build.prepare()
    if build.dropped or build.source is None:
        return None
    return build.table_text


def _templated(model: LookmlModel, own: str, view: str | None, name: str, *,
               variables: dict[tuple[str, str], str]) -> Templated | None:
    found = model.view(view or own)
    if found is None:
        return None
    for key, filter_field in (("parameters", False), ("filter_fields", True)):
        entry = next((e for e in found.named(key) if e["name"] == name), None)
        if entry is not None:
            kind = str(entry.get("type", "string"))
            return Templated(kind=kind, variable=variables.get((found.name, name), name), filter_field=filter_field,
                             default=default_value(kind, entry.get("default_value")))
    return None

