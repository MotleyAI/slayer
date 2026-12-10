"""Rule readings reported: each ``derived_by`` entry not evaluated, and each member a mapping leaves unreadable
(``ontologies/concept-queries`` › Rule readings are reported and never refuse a save)."""

from __future__ import annotations

from slayer.core.warnings import RuleNotEvaluatedWarning
from slayer.ontology.findings import OntologyFinding, not_evaluated_text
from slayer.ontology.ontology import Ontology
from slayer.ontology.readable import readable
from slayer.ontology.rewrite import unreadable
from slayer.ontology.rules import read_rules
from slayer.ontology.use import StoredUse


def entry_warnings(ontology: Ontology) -> list[RuleNotEvaluatedWarning]:
    """One warning per ``derived_by`` entry of ``ontology`` that is not evaluated."""
    head = f"Ontology '{ontology.name}'"
    return [RuleNotEvaluatedWarning(
        ontology=ontology.name, member=r.member, reason=r.reason.value, entry=r.entry, detail=r.detail,
        message=not_evaluated_text(member=r.member, reason=r.reason.value, entry=r.entry, detail=r.detail, head=head))
        for r in read_rules(ontology) if r.reason is not None]


def _targeted(use: StoredUse) -> list[str]:
    """The ontologies ``use``'s resolving mappings target, each once."""
    return list(dict.fromkeys(str((m.data.get("ontology_ref") or {}).get("name")) for m in use.mappings))


def mapping_findings(use: StoredUse, *, mapping: str | None = None) -> list[OntologyFinding]:
    """The members ``use``'s mappings leave unreadable (of the ontology ``mapping`` targets, when given), as
    ``not_evaluated`` findings."""
    out: list[OntologyFinding] = []
    for name in _targeted(use):
        view = readable(use, name)
        if view is None or (mapping is not None and mapping not in view.mappings):
            continue
        for label, problem in unreadable(view):
            concept, _, relationship = label.partition(".")
            out.append(OntologyFinding(
                check="not_evaluated", data_source=use.data_source, mapping=mapping or view.mappings[0],
                ontology=view.ontology.name, concept=concept, relationship=label if relationship else None,
                reason=problem.reason.value, detail=problem.subject))
    return out


def rule_findings(use: StoredUse) -> list[OntologyFinding]:
    """Every ``not_evaluated`` finding of ``use``: each entry not evaluated, then each member left unreadable."""
    out: list[OntologyFinding] = []
    for name in _targeted(use):
        view = readable(use, name)
        if view is None:
            continue
        out += [OntologyFinding(
            check="not_evaluated", data_source=use.data_source, mapping=view.mappings[0], ontology=view.ontology.name,
            concept=r.concept, relationship=r.member if r.relationship else None, constraint=r.entry,
            reason=r.reason.value, detail=r.detail) for r in read_rules(view.ontology) if r.reason is not None]
    return [*out, *mapping_findings(use)]
