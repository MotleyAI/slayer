"""``--select`` and ``--agents``: which cases run, by which agents, how many times."""

from __future__ import annotations

from collections.abc import Sequence
from fnmatch import fnmatchcase

from pydantic import BaseModel, ConfigDict

from slayer.evals.declaration import Declaration, DeclarationProblems, Eval, Problem


class PlannedTrial(BaseModel):
    """One trial to run: a case of an eval, by one agent."""

    model_config = ConfigDict(frozen=True)

    eval_name: str
    case_name: str
    agent_name: str
    trial_index: int


def _selected(evaluation: Eval, case_name: str, selectors: Sequence[str] | None) -> bool:
    return selectors is None or any(
        fnmatchcase(evaluation.name, s) or fnmatchcase(f"{evaluation.name}.{case_name}", s) for s in selectors)


def select_trials(declaration: Declaration, *, selectors: Sequence[str] | None,
                  agents: Sequence[str] | None) -> list[PlannedTrial]:
    """Every trial of the selection; raises :class:`DeclarationProblems` when it is empty or ``agents`` misfits."""
    chosen = [(e, [c for c in e.cases if _selected(e, c.name, selectors)]) for e in declaration.evals]
    chosen = [(e, cases) for e, cases in chosen if cases]
    problems: list[Problem] = []
    if not chosen:
        what = ", ".join(selectors) if selectors else "every eval"
        problems.append(Problem(message=f"the selection matches no case: {what}"))
    if agents is not None:
        listed = {a for e, _ in chosen for a in e.agents}
        problems += [Problem(message=f"--agents names {name!r}, which no selected eval runs")
                     for name in agents if name not in listed]
        problems += [Problem(message="--agents leaves this eval without an agent", file=e.file,
                             where=[f"eval {e.name!r}"])
                     for e, _ in chosen if not set(e.agents) & set(agents)]
    if problems:
        raise DeclarationProblems(problems)
    return [
        PlannedTrial(eval_name=e.name, case_name=c.name, agent_name=a, trial_index=i)
        for e, cases in chosen for c in cases
        for a in e.agents if agents is None or a in agents
        for i in range(c.trials)
    ]
