"""``slayer import-lookml``: a LookML project resolved, converted per datasource and saved, views first, then each
composite and derived table once what it reads is stored."""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field, ValidationError

from slayer.core.errors import CompositeDatasetInvalidError
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.lookml.converter import DerivedPlan, LookmlConverter, LookmlPlan
from slayer.lookml.derived import build_derived
from slayer.lookml.explores import ExplorePlan, build_composite
from slayer.lookml.expressions import Refused
from slayer.lookml.models import LookmlModel, LookmlProject
from slayer.lookml.report import LookmlImportReport

_OWN = re.compile(r"\b(?:field|metric) '([^']+)'", re.I)
_MEMBERS = re.compile(r"\bmembers? '([^']+)'(?: and '([^']+)')?")


class LookmlImportResult(BaseModel):
    """What an import stored, and its report."""

    model_config = {"arbitrary_types_allowed": True}

    saved: list[SlayerDataset] = Field(default_factory=list)
    report: LookmlImportReport = Field(default_factory=LookmlImportReport)


def models_by_datasource(project: LookmlProject, *, datasource: str | None, connections: Mapping[str, str],
                         report: LookmlImportReport) -> dict[str, list[LookmlModel]]:
    """Each datasource with the models whose connection maps to it; an unmapped model is reported."""
    out: dict[str, list[LookmlModel]] = {}
    for model in project.models:
        target = connections.get(model.connection or "") if connections else datasource
        if target is None:
            report.add("dropped", "connection", f"Model {model.name!r} was not imported: its connection "
                       f"{model.connection!r} is mapped to no datasource; add --connection "
                       f"{model.connection}=<datasource>.", model=model.name, file=model.file)
            continue
        out.setdefault(target, []).append(model)
    return out


async def import_project(*, engine: SlayerQueryEngine, groups: Mapping[str, list[LookmlModel]],
                         result: LookmlImportResult) -> None:
    """Convert and save each datasource's models; raises ``UndecidableIdentifierCaseError`` before saving any."""
    plans: list[tuple[LookmlPlan, bool]] = []
    for data_source, models in groups.items():
        config = await _datasource(engine, data_source)
        converter = LookmlConverter(models, data_source=data_source, db_type=config.type if config else None,
                                    offline_reason=None if config else f"datasource {data_source!r} is not configured")
        if config is not None:
            await converter.collect_metadata(client=engine.client_for(config))
        plans.append((converter.convert(), config is not None))
    for plan, configured in plans:
        result.report.warnings.extend(e for e in plan.report.warnings if e not in result.report.warnings)
        await _Writer(plan, engine=engine, result=result, configured=configured).run()


async def _datasource(engine: SlayerQueryEngine, name: str) -> DatasourceConfig | None:
    try:
        return await engine.storage.get_datasource(name)
    except Exception:  # noqa: BLE001
        # The import goes on without the datasource.
        return None


class _Writer:
    """Saves one datasource's plan, each composite or derived table once what it reads is stored or refused."""

    def __init__(self, plan: LookmlPlan, *, engine: SlayerQueryEngine, result: LookmlImportResult,
                 configured: bool) -> None:
        self.plan = plan
        self.configured = configured
        self.engine = engine
        self.result = result
        self.stored: dict[str, SlayerDataset] = {}
        self.failed: set[str] = set()

    def report(self, severity: Any, category: str, message: str, **where: Any) -> None:
        self.result.report.add(severity, category, message, **where)

    async def run(self) -> None:
        await self._save_views()
        pending: list[ExplorePlan | DerivedPlan] = [*self.plan.explores, *self.plan.derived]
        planned = {d.name for d in self.plan.views} | {_name(p) for p in pending}
        self.failed |= {d for p in pending for d in self._needs(p) if d not in planned}
        while pending:
            ready = [p for p in pending if all(d in self.stored or d in self.failed for d in self._needs(p))]
            if not ready:
                for item in pending:
                    self.report("dropped", "cycle", f"{_name(item)!r} was not imported: what it reads forms a "
                                f"cycle.", dataset_name=_name(item))
                return
            for item in ready:
                pending.remove(item)
                await (self._composite(item) if isinstance(item, ExplorePlan) else self._derived(item))

    async def _save_views(self) -> None:
        failures = await self.engine.storage.save_datasets(self.plan.views)
        refused = {f.name: f.error for f in failures}
        for dataset in self.plan.views:
            if dataset.name not in refused:
                self._keep(dataset)
                continue
            self.failed.add(dataset.name)
            self.report("dropped", "save_failed", f"Dataset {dataset.name!r} was not stored: "
                        f"{_first_line(refused[dataset.name])}.", dataset_name=dataset.name)

    def _keep(self, dataset: SlayerDataset) -> None:
        self.stored[dataset.name] = dataset
        self.result.saved.append(dataset)

    @staticmethod
    def _needs(item: ExplorePlan | DerivedPlan) -> list[str]:
        if isinstance(item, ExplorePlan):
            return [m.dataset for m in item.members]
        return [item.population]

    async def _composite(self, plan: ExplorePlan) -> None:
        def where(**extra: Any) -> dict[str, Any]:
            return {"model": plan.model, "explore": plan.explore, "dataset_name": plan.name, "file": plan.file,
                    **extra}

        for _ in range(len(plan.own) + len(plan.members) + 2):
            reasons = await self._attempt(plan, where=where)
            if reasons is None:
                return
            found = self._without_refused(plan, reasons, where=where)
            if found is None:
                return
            plan = found
        self.failed.add(plan.name)

    async def _attempt(self, plan: ExplorePlan, *, where: Any) -> list[str] | None:
        """Why the composite was refused; ``None`` once it is stored, or (reported) its base is missing."""
        try:
            dataset = build_composite(plan, stored=self.stored, data_source=self.plan.data_source,
                                      report=lambda *a, **k: self.report(*a, **where(**k)))
        except Exception as exc:  # noqa: BLE001
            # Sorted like a refusal.
            return [_first_line(exc)]
        if dataset is None:
            self.failed.add(plan.name)
            self.report("dropped", "explore_dropped", f"Explore {plan.explore!r} was not imported: its base view did "
                        f"not import.", **where())
            return None
        try:
            if self.configured:
                await self.engine.save_dataset(dataset)
            else:  # no datasource to plan a read against: storage's checks alone
                await self.engine.storage.save_dataset(dataset)
        except CompositeDatasetInvalidError as exc:
            return list(exc.reasons)
        except Exception as exc:  # noqa: BLE001
            # Sorted like a refusal.
            return [_first_line(exc)]
        self._keep(await self.engine.storage.get_dataset(dataset.name, data_source=dataset.data_source) or dataset)
        return None

    def _without_refused(self, plan: ExplorePlan, reasons: list[str], *, where: Any) -> ExplorePlan | None:
        """``plan`` without what ``reasons`` refuse; ``None`` (reported) when one names nothing it can drop."""
        own = {o.name for o in plan.own}
        aliases = {m.alias for m in plan.members[1:]}
        drop_own: dict[str, str] = {}
        drop_members: dict[str, str] = {}
        for reason in reasons:
            named = [n for n in _OWN.findall(reason) if n in own]
            members = [a for m in _MEMBERS.findall(reason) for a in m if a in aliases]
            if named:
                drop_own.setdefault(named[0], reason)
            elif members:
                for alias in members:
                    drop_members.setdefault(alias, reason)
            else:
                self.failed.add(plan.name)
                self.report("dropped", "explore_dropped", f"Explore {plan.explore!r} was not imported: "
                            f"{'; '.join(reasons)}.", **where())
                return None
        for name, reason in drop_own.items():
            item = next(o for o in plan.own if o.name == name)
            self.report("dropped", "cross_view", f"{item.kind.capitalize()} {item.view}.{item.item} was not "
                        f"imported on explore {plan.explore!r}: {reason}.", **where(field=item.item))
        for alias in sorted(plan.dependents(set(drop_members)), key=[m.alias for m in plan.members].index):
            reason = drop_members.get(alias, "it is joined from a join that did not import")
            self.report("dropped", "join_dropped", f"Join {alias!r} of explore {plan.explore!r} was not imported: "
                        f"{reason}.", **where(field=alias))
        plan = plan.without(set(drop_members))
        return plan.model_copy(update={"own": [o for o in plan.own if o.name not in drop_own]})

    async def _derived(self, item: DerivedPlan) -> None:
        explore = self.plan.explore(item.population)
        where = {"model": item.model, "view": item.view, "dataset_name": item.dataset}
        if not self.configured:
            self.failed.add(item.dataset)
            self.report("dropped", "view_dropped", f"View {item.view!r} was not imported: a derived table of an "
                        f"explore takes its fields from running its query, and datasource "
                        f"{self.plan.data_source!r} is not configured.", **where)
            return
        if explore is None or item.population not in self.stored:
            self.failed.add(item.dataset)
            self.report("dropped", "view_dropped", f"View {item.view!r} was not imported: its explore_source "
                        f"{item.explore!r} did not import.", **where)
            return
        try:
            dataset = build_derived(name=item.dataset, data_source=self.plan.data_source, source=item.source,
                                    explore=explore, names=self.plan.names, description=item.description)
            await self.engine.save_dataset(dataset)
        except Refused as exc:
            self.failed.add(item.dataset)
            self.report("dropped", "view_dropped", f"View {item.view!r} was not imported: {exc}.", **where)
            return
        except Exception as exc:  # noqa: BLE001
            # Reported, the rest of the import goes on.
            self.failed.add(item.dataset)
            self.report("dropped", "view_dropped", f"View {item.view!r} was not imported: its query over "
                        f"{item.explore!r} does not run ({_first_line(exc)}).", **where)
            return
        self._keep(await self.engine.storage.get_dataset(item.dataset, data_source=self.plan.data_source) or dataset)


def _name(item: ExplorePlan | DerivedPlan) -> str:
    return item.name if isinstance(item, ExplorePlan) else item.dataset


def _first_line(exc: BaseException | str) -> str:
    if isinstance(exc, ValidationError):
        return "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())
    text = str(exc).strip()
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) > 1 and lines[0].endswith(":"):
        return " ".join(lines[:4])
    return lines[0] if lines else type(exc).__name__


def write_report(report: LookmlImportReport, path: Path) -> None:
    """The report as JSON at ``path``."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(report.model_dump_json(indent=2, exclude_none=True) + "\n",  # NOSONAR(S8707) — user's --report path
                    encoding="utf-8")
