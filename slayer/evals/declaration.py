"""The eval file format, its fallbacks, and the checks made on the files before any agent runs."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Annotated, Any, Literal

import duckdb
from pydantic import BaseModel, ConfigDict, Field, PositiveInt, ValidationError, field_validator, model_validator

from slayer.core.document_text import parse_document_text
from slayer.core.errors import UnreadableDocumentError

REASONING_EFFORTS = ("none", "minimal", "low", "medium", "high", "xhigh", "max")
_SECONDS = {"h": 3600, "m": 60, "s": 1}
_KINDS = {"agents": "agent", "evals": "eval", "cases": "case", "assertions": "assertion", "columns": "column"}


class Problem(BaseModel):
    """One thing wrong with the declaration, the selection or the environment."""

    model_config = ConfigDict(frozen=True)

    message: str
    file: str | None = None
    where: list[str] = Field(default_factory=list)

    def __str__(self) -> str:
        place = ", ".join(self.where)
        prefix = ": ".join(p for p in (self.file, place) if p)
        return f"{prefix}: {self.message}" if prefix else self.message


class DeclarationProblems(Exception):
    """Every problem found before any agent ran."""

    def __init__(self, problems: Sequence[Problem]) -> None:
        self.problems = list(problems)
        super().__init__("\n".join(str(p) for p in self.problems))


def duration_seconds(text: str) -> int:
    """``90s``, ``5m`` or ``1h 30m`` in seconds."""
    total, digits, last = 0, "", -1
    for char in "".join(text.split()):
        if char in "0123456789":
            digits += char
        elif char in _SECONDS and digits and "hms".index(char) > last:
            total, digits, last = total + int(digits) * _SECONDS[char], "", "hms".index(char)
        else:
            last = 3
            break
    if digits or last in (-1, 3):
        raise ValueError(f"{text!r} is not a duration such as 90s, 5m or 1h 30m")
    if total <= 0:
        raise ValueError(f"{text!r} is not a positive duration")
    return total


def _no_spaces(value: str, *, dots: bool) -> str:
    if not value or any(c.isspace() for c in value) or (not dots and "." in value):
        rule = "no spaces" if dots else "no spaces or dots"
        raise ValueError(f"{value!r} is not a valid name: a name is non-empty, with {rule}")
    return value


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class _AgentBase(_Strict):
    name: str
    ai_model: Annotated[str, Field(min_length=1)]
    timeout: str = "5m"
    max_tokens: PositiveInt | None = None
    instructions: str | None = None

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return _no_spaces(value, dots=True)

    @field_validator("timeout")
    @classmethod
    def _timeout(cls, value: str) -> str:
        duration_seconds(value)
        return value

    @property
    def timeout_seconds(self) -> int:
        return duration_seconds(self.timeout)


class ClaudeCodeAgent(_AgentBase):
    """Claude Code through its ACP adapter, fenced to SLayer's tools."""

    type: Literal["claude_code"]
    reasoning_effort: Literal["low", "medium", "high", "xhigh", "max"] | None = None

    @field_validator("ai_model")
    @classmethod
    def _anthropic(cls, value: str) -> str:
        provider, _, model = value.partition("/")
        if provider != "anthropic" or not model:
            raise ValueError(f"a claude_code agent's ai_model is written anthropic/<model>, not {value!r}")
        return value

    @property
    def isolation(self) -> Literal["fenced", "unfenced"]:
        return "fenced"


class AcpAgent(_AgentBase):
    """A user-declared command speaking the Agent Client Protocol."""

    type: Literal["acp"]
    reasoning_effort: Literal["none", "minimal", "low", "medium", "high", "xhigh", "max"] | None = None
    command: Annotated[list[Annotated[str, Field(min_length=1)]], Field(min_length=1)]
    env: dict[str, str] = Field(default_factory=dict)

    @property
    def isolation(self) -> Literal["fenced", "unfenced"]:
        return "unfenced"


Agent = Annotated[ClaudeCodeAgent | AcpAgent, Field(discriminator="type")]


class _NamedAssertion(_Strict):
    name: Annotated[str, Field(min_length=1)]


class DataTest(_NamedAssertion):
    """SQL over the result table ``result``; any row it returns is a failure."""

    type: Literal["data_test"]
    sql: str

    @field_validator("sql")
    @classmethod
    def _one_statement(cls, value: str) -> str:
        try:
            statements = duckdb.extract_statements(value)
        except duckdb.Error as exc:
            raise ValueError(f"does not parse as DuckDB SQL: {' '.join(str(exc).split())}") from None
        if len(statements) != 1:
            raise ValueError(f"must be exactly one SQL statement, not {len(statements)}")
        return value


class LlmJudge(_NamedAssertion):
    """One call to ``model`` grading the work against ``rubric``."""

    type: Literal["llm_judge"]
    model: str
    rubric: str

    @field_validator("model")
    @classmethod
    def _provider(cls, value: str) -> str:
        provider, _, model = value.partition("/")
        if not provider or not model:
            raise ValueError(f"a judge model is written provider/model, not {value!r}")
        return value

    @field_validator("rubric")
    @classmethod
    def _rubric(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("a judge needs a non-empty rubric")
        return value


Assertion = Annotated[DataTest | LlmJudge, Field(discriminator="type")]


class Column(_Strict):
    name: Annotated[str, Field(min_length=1)]
    description: str | None = None


class _TrialOptions(_Strict):
    trials: PositiveInt | None = None
    min_pass_count: PositiveInt | None = None


class _EvalOptions(_TrialOptions):
    agents: Annotated[list[str], Field(min_length=1)] | None = None


class _CaseSpec(_Strict):
    name: str
    question: str
    columns: list[Column] = Field(default_factory=list)
    config: _TrialOptions = Field(default_factory=_TrialOptions)
    assertions: Annotated[list[Assertion], Field(min_length=1)]

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return _no_spaces(value, dots=False)

    @field_validator("question")
    @classmethod
    def _question(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("a case needs a non-empty question")
        return value

    @model_validator(mode="after")
    def _unique(self) -> _CaseSpec:
        problems = []
        by_lower: dict[str, list[str]] = {}
        for column in self.columns:
            by_lower.setdefault(column.name.lower(), []).append(column.name)
        problems += [f"the columns {' and '.join(map(repr, names))} differ only in case or repeat"
                     for names in by_lower.values() if len(names) > 1]
        problems += [f"the assertion name {name!r} repeats" for name in _repeated(a.name for a in self.assertions)]
        if problems:
            raise ValueError("; ".join(problems))
        return self


class _EvalSpec(_Strict):
    name: str
    description: str | None = None
    config: _EvalOptions = Field(default_factory=_EvalOptions)
    cases: Annotated[list[_CaseSpec], Field(min_length=1)]

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return _no_spaces(value, dots=False)

    @model_validator(mode="after")
    def _counts(self) -> _EvalSpec:
        problems = [f"the case name {name!r} repeats" for name in _repeated(c.name for c in self.cases)]
        for case in self.cases:
            trials, min_pass_count = _trial_counts(case=case, options=self.config)
            if min_pass_count > trials:
                problems.append(f"case {case.name!r}: min_pass_count {min_pass_count} is above its {trials} trials")
        if problems:
            raise ValueError("; ".join(problems))
        return self


class _EvalFile(_Strict):
    agents: list[Agent] = Field(default_factory=list)
    evals: list[_EvalSpec] = Field(default_factory=list)


class Case(BaseModel):
    """A case with its trial counts resolved."""

    model_config = ConfigDict(frozen=True)

    name: str
    question: str
    columns: list[Column]
    assertions: list[Assertion]
    trials: int
    min_pass_count: int


class Eval(BaseModel):
    """An eval with its agents and its cases' trial counts resolved."""

    model_config = ConfigDict(frozen=True)

    name: str
    description: str | None
    file: str
    agents: list[str]
    cases: list[Case]


class Declaration(BaseModel):
    """The agents and evals of every eval file of a run."""

    model_config = ConfigDict(frozen=True)

    agents: list[Agent]
    evals: list[Eval]

    def agent(self, name: str) -> ClaudeCodeAgent | AcpAgent:
        return next(a for a in self.agents if a.name == name)


def _repeated(names: Any) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for name in names:
        if name in seen and name not in out:
            out.append(name)
        seen.add(name)
    return out


def _trial_counts(*, case: _CaseSpec, options: _TrialOptions) -> tuple[int, int]:
    trials = case.config.trials or options.trials or 1
    return trials, case.config.min_pass_count or options.min_pass_count or trials


def _item(node: Any, *, index: int, kind: str) -> tuple[Any, str]:
    """The ``index``-th item of ``node`` and its label: its kind and name, else its position."""
    item = node[index] if isinstance(node, list) and index < len(node) else None
    name = item.get("name") if isinstance(item, dict) else None
    return item, f"{kind} {name!r}" if isinstance(name, str) else f"{kind} #{index + 1}"


def _locate(raw: Any, loc: Sequence[Any]) -> tuple[list[str], str | None]:
    """The named items on an error's path through ``raw``, and the key it ends at."""
    where: list[str] = []
    node, key, parent = raw, None, None
    for part in loc:
        if isinstance(part, int):
            node, label = _item(node, index=part, kind=_KINDS.get(str(parent), "item"))
            where.append(label)
            key = None
        elif isinstance(node, dict) and node.get("type") == part:
            continue  # the discriminator's tag, not a key
        else:
            node, key = node.get(part) if isinstance(node, dict) else None, part
        parent = part
    return where, key


def _problem(*, file: str, raw: Any, error: Any) -> Problem:
    """A Pydantic error as a problem naming the file, the items on its path and the key."""
    where, key = _locate(raw, error["loc"])
    kind, message = error["type"], error["msg"].removeprefix("Value error, ")
    given = error.get("input")
    shown = f" (got {given!r})" if kind != "value_error" and isinstance(given, (str, int, float, bool)) else ""
    if kind == "extra_forbidden":
        text = f"unknown key {key!r}"
    elif kind == "missing":
        text = f"missing key {key!r}"
    elif kind.startswith("union_tag"):
        text = message
    else:
        text = f"{key}: {message}{shown}" if key else f"{message}{shown}"
    return Problem(message=text, file=file, where=where)


def _read_file(path: Path) -> tuple[_EvalFile | None, list[Problem]]:
    file = str(path)
    try:
        text = path.read_text(encoding="utf-8")  # NOSONAR(S8707) — reading the eval file the CLI user names is the feature
    except FileNotFoundError:
        return None, [Problem(message="no such eval file", file=file)]
    except OSError as exc:
        return None, [Problem(message=f"cannot be read: {exc.strerror or exc}", file=file)]
    try:
        raw = parse_document_text(text)
    except UnreadableDocumentError as exc:
        return None, [Problem(message=" ".join(reason.split()), file=file) for reason in exc.reasons]
    raw = {} if raw is None else raw
    if not isinstance(raw, dict):
        return None, [Problem(message="an eval file is a mapping with the keys agents and evals", file=file)]
    try:
        return _EvalFile.model_validate(raw), []
    except ValidationError as exc:
        errors = exc.errors(include_url=False, include_context=False)
        return None, [_problem(file=file, raw=raw, error=e) for e in errors]


def _duplicates(places: dict[str, list[str]], *, kind: str) -> list[Problem]:
    return [
        Problem(message=f"{kind} {name!r} is declared more than once: in {' and '.join(files)}", file=files[-1])
        for name, files in places.items() if len(files) > 1
    ]


def _resolved(spec: _EvalSpec, *, file: str, declared: Sequence[str]) -> tuple[Eval, list[Problem]]:
    """``spec`` with its agents and trial counts resolved, and its problems with its agents."""
    names = spec.config.agents if spec.config.agents is not None else list(declared)
    unknown = [n for n in names if n not in declared]
    where = [f"eval {spec.name!r}"]
    problems = [Problem(message=f"names the agent {name!r} more than once", file=file, where=where)
                for name in _repeated(names)]
    if unknown:
        problems.append(Problem(message=f"names agents no file declares: {', '.join(map(repr, unknown))}",
                                file=file, where=where))
    elif not names:
        problems.append(Problem(message="has no agent to run it: no file declares one", file=file, where=where))
    cases = []
    for case in spec.cases:
        trials, min_pass_count = _trial_counts(case=case, options=spec.config)
        cases.append(Case(name=case.name, question=case.question, columns=case.columns,
                          assertions=case.assertions, trials=trials, min_pass_count=min_pass_count))
    evaluation = Eval(name=spec.name, description=spec.description, file=file, agents=list(names), cases=cases)
    return evaluation, problems


def load_declaration(paths: Sequence[Path]) -> Declaration:
    """The declaration of ``paths``; raises :class:`DeclarationProblems` with every problem found."""
    problems: list[Problem] = []
    agents: list[ClaudeCodeAgent | AcpAgent] = []
    specs: list[tuple[str, _EvalSpec]] = []
    agent_places: dict[str, list[str]] = {}
    eval_places: dict[str, list[str]] = {}
    for path in paths:
        parsed, found = _read_file(path)
        problems += found
        if parsed is None:
            continue
        for agent in parsed.agents:
            agents.append(agent)
            agent_places.setdefault(agent.name, []).append(str(path))
        for spec in parsed.evals:
            specs.append((str(path), spec))
            eval_places.setdefault(spec.name, []).append(str(path))
    problems += _duplicates(agent_places, kind="agent") + _duplicates(eval_places, kind="eval")
    declared = list(dict.fromkeys(a.name for a in agents))
    evals: list[Eval] = []
    for file, spec in specs:
        evaluation, found = _resolved(spec, file=file, declared=declared)
        evals.append(evaluation)
        problems += found
    if problems:
        raise DeclarationProblems(problems)
    return Declaration(agents=agents, evals=evals)
