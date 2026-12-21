"""Spec: cli/compile › compile prints the SQL slayer query's dry run prints (The vendored corpus on every dialect);
An offline compile opens nothing (No connection across the corpus)."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

import pytest

from tests._cli_inprocess import CliResult
from tests._compile_fixtures import (
    SCOTT, TIER1_TYPES, compile_cli, error_lines, no_connection, outcome_problem, reference_store, storage_env,
    store_dry_run, tree,
)
from tests._ossie_gate import TIER1
from tests._ossie_gate_suite import (
    QUERY_CONFORMANCES, SLAYER_READINGS, QueryCase, WideCase, case_state, cases, compile_state, query_case_state,
    query_cases,
)

#: Datasource type → the gate engine it is.
ENGINE_OF = dict(zip(TIER1_TYPES, TIER1))


class _Stores:
    """One reference store per (datasource type, model set), built on first use."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self._built: dict[tuple[str, tuple[Path, ...]], Path] = {}

    def get(self, ds_type: str, models: tuple[Path, ...]) -> Path:
        key = (ds_type, models)
        if key not in self._built:
            self._built[key] = reference_store(self.root / f"{ds_type}-{len(self._built)}", ds_type=ds_type,
                                               models=models)
        return self._built[key]


@pytest.fixture(scope="module")
def stores(tmp_path_factory: pytest.TempPathFactory) -> _Stores:
    return _Stores(tmp_path_factory.mktemp("compile_references"))


@pytest.fixture(scope="module")
def inline_models(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    """Each model a query script defines inline, as a document file."""
    root = tmp_path_factory.mktemp("inline_models")
    out = {}
    for case in query_cases():
        for name, text in case.inline_models.items():
            out[name] = root / f"{name}.ossie.yaml"
            out[name].write_text(text, encoding="utf-8")
    return out


def _model_args(models: tuple[Path, ...]) -> list[str]:
    return [arg for model in models for arg in ("--model", str(model))]


def _wide_args(case: WideCase, conformance: str) -> list[str]:
    """The case's query with its result binding, which applies under ``ossie`` only."""
    binding = ["--result-binding", case.binding] if conformance == "ossie" else []
    return ["--conformance", conformance, *binding]


def _declared_wide(case: WideCase, *, ds_type: str, conformance: str) -> Callable[[CliResult], str | None] | None:
    """The check of the case's declared outcome; None where it declares none (a gap, or an error case by default)."""
    if compile_state(case.name).state == "gap":
        return None
    if conformance == "ossie":
        return _refused_with(f"OssieQueryError: {case.error}") if case.error else _printed_sql
    if not case.name.startswith("a"):
        return None
    refusal = case_state(case.name, ENGINE_OF[ds_type]).default_refusal
    return _refused_with(f"Error: {refusal.__name__}") if refusal else _printed_sql


def _declared_query(case: QueryCase, *, ds_type: str, conformance: str) -> Callable[[CliResult], str | None] | None:
    state = query_case_state(case.name, ENGINE_OF[ds_type])
    if state.state == "gap":
        return None
    if conformance == "slayer" and case.name in SLAYER_READINGS:
        return _printed_sql
    return _refused if case.error is not None or state.state == "refused" else _printed_sql


def _printed_sql(result: CliResult) -> str | None:
    if result.returncode == 0 and result.stdout.strip():
        return None
    return f"expected SQL, got exit {result.returncode}: {result.stderr.strip()}"


def _refused(result: CliResult) -> str | None:
    lines = error_lines(result)
    return None if result.returncode == 1 and len(lines) == 1 else f"expected one refusal line, got {result}"


def _refused_with(prefix: str) -> Callable[[CliResult], str | None]:
    def check(result: CliResult) -> str | None:
        return _refused(result) or (None if error_lines(result)[0].startswith(prefix)
                                    else f"expected {prefix!r}, got {error_lines(result)[0]!r}")

    return check


class _Run:
    """Compiles offline, every reach refused and recorded, against a configured storage that must stay untouched."""

    def __init__(self, tmp_path: Path) -> None:
        self.storage = tmp_path / "configured_storage"
        self.storage.mkdir()
        (self.storage / "sentinel.txt").write_text("untouched", encoding="utf-8")
        self.before = tree(self.storage)
        self.failures: list[str] = []
        self.reached: list[str] = []

    def check(self, case_id: str, *, compile_args: list[str], reference: CliResult,
              declared: Callable[[CliResult], str | None] | None) -> None:
        with no_connection() as reaches:
            compiled = compile_cli(*compile_args, env=storage_env(self.storage))
        self.reached += [f"{case_id}: {call}" for call in reaches.calls]
        for problem in (outcome_problem(compiled, reference), declared(compiled) if declared else None):
            if problem is not None:
                self.failures.append(f"{case_id}: {problem}")

    def finish(self) -> None:
        assert not self.reached, self.reached
        assert tree(self.storage) == self.before
        assert not self.failures, "\n".join(self.failures)


@pytest.mark.parametrize("conformance", QUERY_CONFORMANCES)
@pytest.mark.parametrize("ds_type", TIER1_TYPES)
def test_every_wide_table_case_compiles_as_its_store_dry_run(tmp_path: Path, stores: _Stores, ds_type: str,
                                                             conformance: str) -> None:
    run = _Run(tmp_path)
    for case in cases():
        query = json.dumps(case.query)
        reference = store_dry_run(stores.get(ds_type, (case.model_path,)), query, *_wide_args(case, conformance))
        run.check(case.name, reference=reference,
                  compile_args=[*_model_args((case.model_path,)), "--dialect", ds_type, "--json", query,
                                *_wide_args(case, conformance)],
                  declared=_declared_wide(case, ds_type=ds_type, conformance=conformance))
    run.finish()


@pytest.mark.parametrize("conformance", QUERY_CONFORMANCES)
@pytest.mark.parametrize("ds_type", TIER1_TYPES)
def test_every_query_case_compiles_as_its_store_dry_run(tmp_path: Path, stores: _Stores,
                                                        inline_models: dict[str, Path], ds_type: str,
                                                        conformance: str) -> None:
    run = _Run(tmp_path)
    for case in query_cases():
        models = (SCOTT, *(inline_models[name] for name in sorted(case.inline_models)))
        reference = store_dry_run(stores.get(ds_type, models), "--sql", case.query, "--conformance", conformance)
        run.check(case.name, reference=reference,
                  compile_args=[*_model_args(models), "--dialect", ds_type, "--sql", case.query,
                                "--conformance", conformance],
                  declared=_declared_query(case, ds_type=ds_type, conformance=conformance))
    run.finish()


def test_the_corpus_reaches_every_tier1_type() -> None:
    assert len(TIER1_TYPES) == 12
    assert len(cases()) == 61
    assert len(query_cases()) == 62
