"""The data checks of a datasource's mappings: per mapping its value and required-link checks, per ontology its
``requires`` rules as concept queries for their violations (``ontologies/ontology-use`` › Rules are checked against the
data)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from slayer.core.errors import ConceptQueryError, ConceptQueryReason
from slayer.core.query import SlayerQuery
from slayer.core.syntax import AggCall, DottedRef, Ref, UnaryOp, map_refs
from slayer.ontology.findings import OntologyFinding
from slayer.ontology.names import named
from slayer.ontology.ontology import Ontology
from slayer.ontology.readable import Readable, readable, targeted
from slayer.ontology.rewrite import MAPPING_REASONS, rewrite_concept_queries
from slayer.ontology.rules import RequiresCheck, derived, read_requires_rules
from slayer.ontology.use import SAMPLE_SIZE, CheckPlan, StoredUse, counted, mapping_checks, not_checked, written

VIOLATIONS = "ontology_check_violations"
AGGREGATE = "ontology_check_aggregate_"
AGGREGATES = "ontology_check_aggregates"


def _stage(ontology: Ontology, name: str) -> str:
    """``name``, suffixed until it names no concept of ``ontology`` (stages shadow concepts)."""
    while named(ontology.kinds, name) is not None:
        name += "_"
    return name


def _object_plan(ontology: Ontology, check: RequiresCheck, finding: OntologyFinding) -> CheckPlan:
    """The objects of ``check``'s population within its scope for which its condition does not hold."""
    violations = _stage(ontology, VIOLATIONS)
    aliases = [f"s{i}" for i in range(len(check.keys))]
    stage = {"name": violations, "ontology": ontology.name, "population": check.population,
             "dimensions": [{"field": written(k), "alias": a} for k, a in zip(check.keys, aliases)],
             "filters": [*(written(s) for s in check.scope), written(UnaryOp(op="not", operand=check.condition))]}
    count = [stage, {"population": violations, "metrics": [counted(violations)]}]
    sample = [stage, {"population": violations, "limit": SAMPLE_SIZE, "dimensions": [
        {"field": written(DottedRef(parts=(violations, a))), "alias": a} for a in aliases]}]
    return CheckPlan(finding=finding, count=count, sample=sample, width=len(aliases))


def _document_plan(ontology: Ontology, check: RequiresCheck, finding: OntologyFinding) -> CheckPlan:
    """One stage per aggregate, combined into one row, counted when the formula does not hold."""
    stages: list[dict[str, Any]] = []
    for i, aggregate in enumerate(check.aggregates):
        stage: dict[str, Any] = {"name": _stage(ontology, f"{AGGREGATE}{i}"), "ontology": ontology.name,
                                 "population": aggregate.population,
                                 "metrics": [{"metric": written(aggregate.metric), "alias": "v"}]}
        if aggregate.condition:
            stage["filters"] = [written(c) for c in aggregate.condition]
        stages.append(stage)
    combined_name = _stage(ontology, AGGREGATES)
    combined = {"name": combined_name, "population": stages[0]["name"], "metrics": [
        {"metric": written(AggCall(source=DottedRef(parts=(s["name"], "v")), agg="max")), "alias": f"a{i}"}
        for i, s in enumerate(stages)]}
    holds = map_refs(check.condition, lambda ref: DottedRef(parts=(combined_name, ref.name)) if isinstance(ref, Ref)
                     else ref)
    final = {"population": combined_name, "filters": [written(UnaryOp(op="not", operand=holds))],
             "metrics": [counted(combined_name)]}
    return CheckPlan(finding=finding, count=[*stages, combined, final])


def _unreadable(plan: CheckPlan, use: StoredUse, ontology: Ontology) -> ConceptQueryError | None:
    """Why the caller's mappings leave ``plan`` unreadable (a derived member read that is not evaluated: its
    dependency); ``None`` when they read it."""
    try:
        rewrite_concept_queries([SlayerQuery.model_validate(q) for q in plan.count], use=use)
    except ConceptQueryError as problem:
        if problem.reason not in MAPPING_REASONS and derived(ontology, problem.subject):
            return ConceptQueryError(reason=ConceptQueryReason.UNEVALUATED_DEPENDENCY, subject=problem.subject)
        return problem
    return None


def _rule_plans(use: StoredUse, view: Readable) -> Iterator[CheckPlan | OntologyFinding]:
    """Each ``requires`` entry of ``view``'s ontology at document, entity or relationship level as a data check, and
    each entry not checked with its reason."""
    ontology = view.ontology
    base: dict[str, Any] = {"data_source": use.data_source, "mapping": view.mappings[0], "ontology": ontology.name}
    for reading in read_requires_rules(ontology):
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
        plan = _document_plan(ontology, reading.check, finding) if reading.level == "document" else \
            _object_plan(ontology, reading.check, finding)
        problem = _unreadable(plan, use, ontology)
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
