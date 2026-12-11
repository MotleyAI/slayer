"""The data checks of a datasource's mappings: per mapping its value and required-link checks, per ontology its
``requires`` rules as concept queries for their violations (``ontologies/ontology-use`` › Rules are checked against the
data)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from slayer.core.errors import ConceptQueryError
from slayer.core.query import SlayerQuery
from slayer.core.syntax import AggCall, DottedRef, Ref, UnaryOp, map_refs
from slayer.ontology.findings import OntologyFinding
from slayer.ontology.readable import Readable, readable, targeted
from slayer.ontology.rewrite import rewrite_concept_queries
from slayer.ontology.rules import RequiresCheck, read_requires_rules
from slayer.ontology.use import SAMPLE_SIZE, CheckPlan, StoredUse, counted, mapping_checks, not_checked, written

VIOLATIONS = "ontology_check_violations"
AGGREGATE = "ontology_check_aggregate_"
AGGREGATES = "ontology_check_aggregates"


def _object_plan(ontology: str, check: RequiresCheck, finding: OntologyFinding) -> CheckPlan:
    """The objects of ``check``'s population within its scope for which its condition does not hold."""
    columns = [f"s{i}" for i in range(len(check.keys))]
    stage = {"name": VIOLATIONS, "ontology": ontology, "population": check.population,
             "dimensions": [{"field": written(k), "alias": c} for k, c in zip(check.keys, columns)],
             "filter": [*(written(s) for s in check.scope), written(UnaryOp(op="not", operand=check.condition))]}
    count = [stage, {"population": VIOLATIONS, "metrics": [counted(VIOLATIONS)]}]
    sample = [stage, {"population": VIOLATIONS, "limit": SAMPLE_SIZE, "dimensions": [
        {"field": written(DottedRef(parts=(VIOLATIONS, c))), "alias": c} for c in columns]}]
    return CheckPlan(finding=finding, count=count, sample=sample, width=len(columns))


def _document_plan(ontology: str, check: RequiresCheck, finding: OntologyFinding) -> CheckPlan:
    """One stage per aggregate, combined into one row, counted when the formula does not hold."""
    stages: list[dict[str, Any]] = []
    for i, aggregate in enumerate(check.aggregates):
        stage: dict[str, Any] = {"name": f"{AGGREGATE}{i}", "ontology": ontology, "population": aggregate.population,
                                 "metrics": [{"metric": written(aggregate.metric), "alias": "v"}]}
        if aggregate.condition:
            stage["filter"] = [written(c) for c in aggregate.condition]
        stages.append(stage)
    combined = {"name": AGGREGATES, "population": f"{AGGREGATE}0", "metrics": [
        {"metric": written(AggCall(source=DottedRef(parts=(s["name"], "v")), agg="max")), "alias": f"a{i}"}
        for i, s in enumerate(stages)]}
    holds = map_refs(check.condition, lambda ref: DottedRef(parts=(AGGREGATES, ref.name)) if isinstance(ref, Ref)
                     else ref)
    final = {"population": AGGREGATES, "filter": [written(UnaryOp(op="not", operand=holds))],
             "metrics": [counted(AGGREGATES)]}
    return CheckPlan(finding=finding, count=[*stages, combined, final])


def _unreadable(plan: CheckPlan, use: StoredUse) -> ConceptQueryError | None:
    """Why the caller's mappings leave ``plan`` unreadable; ``None`` when they read it."""
    try:
        rewrite_concept_queries([SlayerQuery.model_validate(q) for q in plan.count], use=use)
    except ConceptQueryError as problem:
        return problem
    return None


def _rule_plans(use: StoredUse, view: Readable) -> Iterator[CheckPlan | OntologyFinding]:
    """Each ``requires`` entry of ``view``'s ontology at document, entity or relationship level as a data check, and
    each entry not checked with its reason."""
    name = view.ontology.name
    base: dict[str, Any] = {"data_source": use.data_source, "mapping": view.mappings[0], "ontology": name}
    for reading in read_requires_rules(view.ontology):
        if reading.required_link:
            continue
        where: dict[str, Any] = {"concept": reading.concept, "constraint": reading.entry,
                                 "relationship": reading.member if reading.relationship else None}
        if reading.reason is not None:
            yield not_checked(**base, **where, reason=reading.reason, detail=reading.detail or reading.entry)
            continue
        if reading.level == "value" or reading.check is None:
            continue
        finding = OntologyFinding(check="rule", **base, **where)
        plan = _document_plan(name, reading.check, finding) if reading.level == "document" else \
            _object_plan(name, reading.check, finding)
        problem = _unreadable(plan, use)
        yield plan if problem is None else not_checked(**base, **where, reason=problem.reason, detail=problem.subject)


def ontology_checks(use: StoredUse) -> tuple[list[OntologyFinding], list[CheckPlan]]:
    """``use``'s findings that need no database, and the plans of its data checks."""
    findings, plans = mapping_checks(use)
    for name in targeted(use):
        view = readable(use, name)
        for item in _rule_plans(use, view) if view is not None else ():
            if isinstance(item, CheckPlan):
                plans.append(item)
            else:
                findings.append(item)
    return findings, plans
