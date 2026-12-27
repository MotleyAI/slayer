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
from slayer.lookml.liquid import Templated, Variable, default_value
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
        self.view_names: dict[str, str] = {}

    async def collect_metadata(self, *, client: SqlClient) -> None:
        """Read each source and probe conversion asks for; ``convert`` then reads no database."""
        if self.dialect is None:
            self.dialect = dialect_for_ds_type(client.datasource.type)
            self.live.dialect = self.dialect.sqlglot_name
        await self.live.collect(client=client, convert=self.convert)

    def convert(self) -> LookmlPlan:
        self.view_names = {}
        report = LookmlImportReport()
        plan = LookmlPlan(data_source=self.data_source, report=report)
        names = _Names(report)
        folder = Folder(self.dialect)
        variables = self._variables(report)
        model_builds = [(model, self._view_builds(model, report=report, folder=folder, names=names,
                                                  variables=variables)) for model in self.models]
        self._plan_explores(model_builds, plan=plan, names=names, variables=variables)
        produced: dict[str, tuple[str, SlayerDataset]] = {}
        for model, builds in model_builds:
            plan.names.update({b.dataset_name: dict(b.names) for b in builds.values()})
            for build in builds.values():
                self._finish(build, model=model, plan=plan, produced=produced)
            _DerivedTables(model, builds, plan=plan, names=names).plan()
        if folder.undecidable:
            raise UndecidableIdentifierCaseError(folder.undecidable)
        return plan

    def _view_builds(self, model: LookmlModel, *, report: LookmlImportReport, folder: Folder, names: _Names,
                     variables: dict[tuple[str, str], str]) -> dict[str, ViewBuild]:
        """Each view of ``model`` read, its dataset named once per datasource."""
        ctx = Context(model=model, data_source=self.data_source, dialect=self.dialect, live=self.live, report=report,
                      folder=folder, table_of=lambda _: None,
                      templated=lambda own, view, name: _templated(model, own, view, name, variables=variables))
        builds = {v.name: ViewBuild(v, ctx=ctx, dataset_name="") for v in model.views}
        for build in builds.values():
            if build.view.name not in self.view_names:
                self.view_names[build.view.name] = names.take(f"{build.view.name}_view", model=model.name,
                                                              view=build.view.name)
            build.dataset_name = self.view_names[build.view.name]
        ctx.table_of = lambda view: _table_of(builds, view)
        for build in builds.values():
            build.prepare()
        return builds

    def _plan_explores(self, model_builds: list[tuple[LookmlModel, dict[str, ViewBuild]]], *, plan: LookmlPlan,
                       names: _Names, variables: dict[tuple[str, str], str]) -> None:
        counts = Counter(e.name for m in self.models for e in m.explores)
        for model, builds in model_builds:
            for explore in model.explores:
                wanted = f"{model.name}_{explore.name}" if counts[explore.name] > 1 else explore.name
                if wanted != explore.name:
                    plan.report.add("info", "names", f"Explore {explore.name!r} is declared by several models, so "
                                    f"model {model.name!r}'s imports as {wanted!r}.", model=model.name,
                                    explore=explore.name)
                planner = ExplorePlanner(
                    explore, model=model.name, name=names.take(wanted, model=model.name, explore=explore.name),
                    views=builds, report=plan.report,
                    templated=lambda own, view, local, m=model: _templated(m, own, view, local, variables=variables))
                if (found := planner.plan()) is not None:
                    plan.explores.append(found)

    @staticmethod
    def _finish(build: ViewBuild, *, model: LookmlModel, plan: LookmlPlan,
                produced: dict[str, tuple[str, SlayerDataset]]) -> None:
        """The view's dataset added to ``plan``, once per datasource: the first model's."""
        dataset = build.finish()
        if dataset is None:
            return
        first = produced.get(build.view.name)
        if first is None:
            produced[build.view.name] = (model.name, dataset)
            plan.views.append(dataset)
        elif first[1] != dataset:
            plan.report.add("info", "views", f"View {build.view.name!r} reads differently in models {first[0]!r} and "
                            f"{model.name!r}; model {first[0]!r}'s imports.", model=model.name, view=build.view.name)

    def _variables(self, report: LookmlImportReport) -> dict[tuple[str, str], str]:
        """Each parameter's and filter field's variable: its name, view-prefixed when two views declare it."""
        owners: dict[str, list[str]] = {}
        for view, name in ((v, e["name"]) for m in self.models for v in m.views
                           for key in ("parameters", "filter_fields") for e in v.named(key)):
            if view.name not in owners.setdefault(name, []):
                owners[name].append(view.name)
        out: dict[tuple[str, str], str] = {}
        taken = set(owners)
        for name, views in owners.items():
            if len(views) == 1:
                out[(views[0], name)] = name
                continue
            for view in views:
                variable, n = f"{view}_{name}", 2
                while variable in taken:
                    variable, n = f"{view}_{name}_{n}", n + 1
                taken.add(variable)
                out[(view, name)] = variable
                report.add("info", "variables", f"Parameter {name!r} of view {view!r} is the variable {variable}, "
                           f"as {', '.join(v for v in views if v != view)} declares {name!r} too.", view=view,
                           field=name)
        return out


class _DerivedTables:
    """One model's native derived tables: the composite each one's query reads, or why it does not import."""

    def __init__(self, model: LookmlModel, builds: dict[str, ViewBuild], *, plan: LookmlPlan, names: _Names) -> None:
        self.model = model
        self.plan_out = plan
        self.names = names
        self.sources = {name: b for name, b in builds.items() if b.derived is not None and not b.dropped}
        self.explores = {e.explore: e for e in plan.explores if e.model == model.name}

    def needs(self, view: str) -> list[str]:
        """The views derived table ``view``'s query reads: its columns' and filters' joins, their joins, and what
        its explore always applies."""
        derived = self.sources[view].derived
        source = self.explores.get(derived.explore) if derived is not None else None
        if source is None or derived is None:
            return []
        fields = [f for _, f in derived.columns] + [str(p.get("field", "")) for p in derived.filters]
        wanted = {alias for f in fields for alias in source.reads_of(f)}
        wanted |= set(source.always) | {a for _, reads in source.filters for a in reads}
        reached: set[str] = set()
        while wanted - reached:
            alias = (wanted - reached).pop()
            reached.add(alias)
            if (member := source.member(alias)) is not None:
                wanted |= set(member.reads)
        return [m.view for m in source.members if m.alias in reached]

    def depends(self, view: str, target: str, stack: frozenset[str] = frozenset()) -> bool:
        """Whether view ``view`` is ``target``, or a derived table whose query reads it; a cycle counts."""
        if view == target or view in stack:
            return True
        return view in self.sources and any(self.depends(v, target, stack | {view}) for v in self.needs(view))

    def plan(self) -> None:
        for view, build in self.sources.items():
            derived = build.derived
            assert derived is not None
            first = next((d for d in self.plan_out.derived if d.dataset == build.dataset_name), None)
            if first is not None:
                if first.source != derived or not self._same_explore(first, derived.explore):
                    self.plan_out.report.add("info", "views", f"View {view!r} reads differently in models "
                                             f"{first.model!r} and {self.model.name!r}; model {first.model!r}'s "
                                             f"imports.", model=self.model.name, view=view)
                continue
            population, reason = self._population(view, derived)
            if reason is not None:
                build.report("dropped", "view_dropped", f"View {view!r} was not imported: {reason}.", kind="view",
                             entry={"name": view, "derived_table": build.view.get("derived_table")})
                continue
            self.plan_out.derived.append(DerivedPlan(
                model=self.model.name, view=view, dataset=build.dataset_name, source=derived,
                explore=derived.explore, population=population, description=build.view.get("description")))

    def _same_explore(self, first: DerivedPlan, explore: str) -> bool:
        """Whether this model's explore ``explore`` reads the rows ``first``'s does."""
        theirs = next((e for e in self.plan_out.explores if e.model == first.model and e.explore == first.explore
                       and not e.hidden), None)
        ours = self.explores.get(explore)
        return theirs is not None and ours is not None and _rows_of(theirs) == _rows_of(ours)

    def _population(self, view: str, derived: DerivedSource) -> tuple[str, str | None]:
        """``(composite the query reads, why it does not import)``."""
        explore = self.explores.get(derived.explore)
        if derived.refused is not None:
            return "", derived.refused
        if explore is None:
            return "", f"its explore_source {derived.explore!r} did not import"
        gone = explore.dependents({m.alias for m in explore.members if self.depends(m.view, view)})
        if gone & set(explore.always):
            return "", (f"explore {explore.explore!r} lists {', '.join(sorted(gone & set(explore.always)))} under "
                        f"always_join, so Looker's own query for it would need it")
        if any(set(reads) & gone for _, reads in explore.filters):
            return "", (f"explore {explore.explore!r}'s sql_always_where reads it, so Looker's own query for it "
                        f"would need it")
        if not gone:
            return explore.name, None
        hidden = explore.without(gone).model_copy(update={
            "name": self.names.take(f"{explore.name}_for_{view}", model=self.model.name, view=view), "hidden": True})
        self.plan_out.explores.append(hidden)
        return hidden.name, None


def _rows_of(explore: ExplorePlan) -> dict[str, Any]:
    """What decides the rows of ``explore``: everything but its names and presentation."""
    return explore.model_dump(exclude={"name", "model", "file", "hidden", "description", "label"})


def _table_of(builds: dict[str, ViewBuild], name: str) -> tuple[str, list[Variable]] | None:
    """What ``${name.SQL_TABLE_NAME}`` reads, the view's table or its query in parentheses, with its variables."""
    build = builds.get(name)
    if build is None:
        return None
    build.prepare()
    if build.dropped or build.source is None or build.table_text is None:
        return None
    return build.table_text, list(build.liquid.values())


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

