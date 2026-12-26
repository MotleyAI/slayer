"""Ossie's semantic validity rules for a schema-valid semantic-model document (upstream ``validate.py``'s errors).

Names compare case-insensitively (queries/identifier-case), so a case-only collision is an error here.
"""

from __future__ import annotations

import json
import threading
from collections import Counter, OrderedDict
from collections.abc import Iterator
from functools import lru_cache
from typing import Any

import sqlglot
from pydantic import BaseModel
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import ParseError, TokenError
from sqlglot.tokenizer_core import TokenType

from slayer.core.names import text_words
from slayer.core.minting import mint
from slayer.core.errors import agg_in_field_text
from slayer.core.syntax import filtered_spans

__all__ = ["PORTABLE_DIALECT", "SQLGLOT_DIALECTS", "agg_arguments", "agg_calls", "columns",
           "distinct_source_agg", "is_agg_call", "parse_ossie_sql", "portable_construct_problem", "portable_problem", "reads_source_measure",
           "foreign_qualifiers", "nonportable_qualifiers", "semantic_errors", "source_measure", "unwindowed_aggregates", "validity_warnings"]

PORTABLE_DIALECT = "OSSIE_SQL_2026"
#: Ossie dialect tokens upstream syntax-checks, each with its sqlglot reader (``None`` = the default reader).
SQLGLOT_DIALECTS: dict[str, str | None] = {
    "ANSI_SQL": None, PORTABLE_DIALECT: None, "SNOWFLAKE": "snowflake", "DATABRICKS": "databricks",
    "BIGQUERY": "bigquery", "TRINO": "trino", "CLICKHOUSE": "clickhouse", "POSTGRES": "postgres",
    "REDSHIFT": "redshift",
}
_SOURCE = "source"
_DATE_PART_FUNCTIONS = {"DATEADD", "DATE_PART", "DATEPART", "PGDATE_PART", "TIMESTAMPADD"}
_UNIT_SLOT = (exp.DateAdd, exp.DateDiff, exp.TimestampDiff)
_STATEMENTS = (exp.Create, exp.Drop, exp.Delete, exp.Insert, exp.Update, exp.Merge, exp.Alter, exp.Command,
               exp.Grant, exp.Use, exp.Set, exp.Transaction, exp.Commit, exp.Rollback)


class _Expr(BaseModel):
    kind: str
    dataset: str
    name: str
    dialect: str
    text: str
    #: The top-level ``sql``: the only ``OSSIE_SQL_2026`` text the portable rules check.
    portable: bool = False
    #: A ``nonportable_dialects`` entry labelled ``OSSIE_SQL_2026``: carried, never read.
    opaque: bool = False

    def label(self, model: str) -> str:
        what = {"field": f"Field '{self.dataset}.{self.name}'", "dataset_metric": f"Metric '{self.dataset}.{self.name}'"}
        return f"{what.get(self.kind, f'Metric {self.name!r}')} in model '{model}' ({self.dialect})"


def _fold(name: Any) -> str | None:
    return name.casefold() if isinstance(name, str) and name else None


def _duplicates(names: list[str]) -> list[str]:
    """Names declared more than once, compared case-insensitively, in first-seen spelling."""
    first: dict[str, str] = {}
    counts = Counter(n.casefold() for n in names)
    for n in names:
        first.setdefault(n.casefold(), n)
    return [first[k] for k, c in counts.items() if c > 1]


def _names(items: list[dict[str, Any]] | None) -> list[str]:
    return [i["name"] for i in items or [] if isinstance(i.get("name"), str)]


def _unique_names(data: dict[str, Any], model: str) -> list[str]:
    out = [f"[Unique] Duplicate dataset name '{d}' in model '{model}'" for d in _duplicates(_names(data["datasets"]))]
    for dataset in data["datasets"]:
        fields, metrics = _names(dataset.get("fields")), _names(dataset.get("metrics"))
        where = f"dataset '{dataset['name']}'"
        out += [f"[Unique] Duplicate field name '{d}' in {where}" for d in _duplicates(fields)]
        out += [f"[Unique] Duplicate metric name '{d}' in {where}" for d in _duplicates(metrics)]
        shared = {f.casefold(): f for f in fields}
        out += [f"[Unique] Name '{shared[m.casefold()]}' in {where} is used by both a field and a dataset-scoped "
                "metric; a dataset's fields and metrics share one namespace"
                for m in dict.fromkeys(metrics) if m.casefold() in shared]
    out += [f"[Unique] Duplicate metric name '{d}' in model '{model}'" for d in _duplicates(_names(data.get("metrics")))]
    out += [f"[Unique] Duplicate relationship name '{d}' in model '{model}'"
            for d in _duplicates(_names(data.get("relationships")))]
    return out


def _field_names(dataset: dict[str, Any] | None) -> set[str]:
    return {n.casefold() for n in _names((dataset or {}).get("fields"))}


def _undeclared(used: list[str], declared: set[str]) -> list[str]:
    return list(dict.fromkeys(n for n in used if n.casefold() not in declared))


def _missing(prefix: str, where: str, names: list[str], owner: str) -> str:
    listed = ", ".join(repr(n) for n in sorted(names))
    return (f"[Reference] {prefix}: {where} references undeclared {'field' if len(names) == 1 else 'fields'} "
            f"{listed}. {where} must be field names of {owner}.")


def _dataset_keys(dataset: dict[str, Any], model: str) -> list[str]:
    out: list[str] = []
    declared = _field_names(dataset)
    prefix = f"Dataset '{dataset['name']}' in model '{model}'"
    owner = f"dataset '{dataset['name']}'"
    for label, key in [("primary_key", dataset.get("primary_key")),
                       *[(f"unique_keys {k}", k) for k in dataset.get("unique_keys") or []]]:
        if key:
            out += [f"[Unique] {prefix}: {label} names field '{d}' more than once" for d in _duplicates(key)]
    if missing := _undeclared(dataset.get("primary_key") or [], declared):
        out.append(_missing(prefix, "primary_key", missing, owner))
    if missing := _undeclared([n for k in dataset.get("unique_keys") or [] for n in k], declared):
        out.append(_missing(prefix, "unique_keys", missing, owner))
    return out


def _relationship_references(rel: dict[str, Any], *, by_name: dict[str, dict[str, Any]], model: str) -> list[str]:
    out: list[str] = []
    prefix = f"Relationship '{rel['name']}' in model '{model}'"
    for end in ("from", "to"):
        target = by_name.get(rel[end])
        if target is None:
            out.append(f"[Reference] {prefix} references unknown dataset '{rel[end]}'")
        elif missing := _undeclared(rel[f"{end}_columns"], _field_names(target)):
            out.append(_missing(prefix, f"{end}_columns", missing, f"the {end} dataset '{rel[end]}'"))
    if len(rel["from_columns"]) != len(rel["to_columns"]):
        out.append(f"[Arity] {prefix}: from_columns ({len(rel['from_columns'])}) and to_columns "
                   f"({len(rel['to_columns'])}) must have the same number of columns")
    return out


def _keys_and_references(data: dict[str, Any], model: str) -> list[str]:
    out: list[str] = []
    by_name = {d["name"]: d for d in data["datasets"]}
    for dataset in data["datasets"]:
        out += _dataset_keys(dataset, model=model)
    for rel in data.get("relationships") or []:
        out += _relationship_references(rel, by_name=by_name, model=model)
    return out


def _expressions(member: dict[str, Any], kind: str, dataset: str) -> Iterator[_Expr]:
    expression = member["expression"]
    sql = expression.get("sql")
    if sql is not None:
        yield _Expr(kind=kind, dataset=dataset, name=member["name"], dialect=PORTABLE_DIALECT, text=sql, portable=True)
    for entry in expression.get("nonportable_dialects") or []:
        yield _Expr(kind=kind, dataset=dataset, name=member["name"], dialect=entry["dialect"],
                    text=entry["expression"], opaque=entry["dialect"] == PORTABLE_DIALECT)


def _all_expressions(data: dict[str, Any]) -> Iterator[_Expr]:
    for dataset in data["datasets"]:
        for f in dataset.get("fields") or []:
            yield from _expressions(f, "field", dataset["name"])
        for m in dataset.get("metrics") or []:
            yield from _expressions(m, "dataset_metric", dataset["name"])
    for m in data.get("metrics") or []:
        yield from _expressions(m, "model_metric", "")


def parse_ossie_sql(text: str, dialect: str) -> tuple[exp.Expr | None, str | None]:
    """``text`` parsed as one expression of Ossie ``dialect``: ``(tree, None)``, or ``(None, why)``;
    ``(None, None)`` when the dialect is not one upstream syntax-checks."""
    if dialect not in SQLGLOT_DIALECTS:
        return None, None
    reader = SQLGLOT_DIALECTS[dialect]
    try:
        statements = [s for s in sqlglot.parse(text, read=reader) if s is not None]
    except (ParseError, TokenError, RecursionError):
        statements = None
    if statements is not None:
        if not statements:
            return None, "expression is empty"
        if len(statements) > 1:
            return None, f"expected a single expression but found {len(statements)} statements"
        tree = statements[0]
        if isinstance(tree, exp.Alias):
            return None, _ALIAS
        if not isinstance(tree, _STATEMENTS):
            return tree, None
    try:
        wrapped = sqlglot.parse(f"SELECT {text}", read=reader)
    except (ParseError, TokenError) as e:
        return None, str(e).split("\n")[0]
    except RecursionError:
        return None, "expression is too deeply nested to parse"
    real = [s for s in wrapped if s is not None]
    if len(real) == 1 and isinstance(real[0], exp.Select) and len(real[0].expressions) == 1 \
            and not real[0].args.get("from_"):
        return real[0].expressions[0], None
    return None, "expected an expression, found a statement"


def _is_date_part_name(name: str) -> bool:
    parts = Dialect.DATE_PART_MAPPING
    return name.upper() in parts or name.upper() in parts.values()


def _is_date_part(column: exp.Column, *, default_reader: bool) -> bool:
    parent = column.parent
    if column.table or not _is_date_part_name(column.name):
        return False
    if isinstance(parent, _UNIT_SLOT) and default_reader:
        unit = parent.args.get("unit")
        consumed = isinstance(unit, exp.Var) and _is_date_part_name(unit.name)
        return column.arg_key == "this" and unit is not None and not consumed
    if isinstance(parent, exp.Anonymous) and parent.name.upper() in _DATE_PART_FUNCTIONS:
        return bool(parent.expressions) and parent.expressions[0] is column
    return False


@lru_cache(maxsize=8192)
def _shared_parse(text: str, dialect: str) -> tuple[exp.Expr | None, str | None]:
    """``parse_ossie_sql``, shared across checks: the validity rules only read the tree."""
    return parse_ossie_sql(text, dialect)


def columns(tree: exp.Expr, dialect: str) -> Iterator[exp.Column]:
    """The column references of a parsed expression: no ``*`` and no date-function unit."""
    default_reader = SQLGLOT_DIALECTS.get(dialect) is None
    for column in tree.find_all(exp.Column):
        if not isinstance(column.this, exp.Star) and not _is_date_part(column, default_reader=default_reader):
            yield column
    if not default_reader:
        return
    for node in tree.find_all(*_UNIT_SLOT):
        first, unit = node.this, node.args.get("unit")
        if (isinstance(first, exp.Column) and not first.table and _is_date_part_name(first.name)
                and isinstance(unit, exp.Var) and not _is_date_part_name(unit.name) and unit.name.isidentifier()):
            yield exp.column(unit.name)


#: sqlglot's dedicated ``AGG`` node (from 30.19; ``AGG`` is a generic ``exp.Anonymous`` call before).
_AGG_NODE: type[exp.Expr] | None = getattr(exp, "Agg", None)


def parse_slayer_reading(text: str, dialect: str) -> tuple[exp.Expr | None, str | None]:
    """``text`` parsed as :func:`parse_ossie_sql` does, each ``FILTER`` Mode B reads held where it is written
    (``exp.Filter`` over its term, the metric name ``m`` of ``m FILTER`` included)."""
    try:
        spans = filtered_spans(text) if dialect in SQLGLOT_DIALECTS else ()
    except ValueError:
        spans = ()
    if not spans:
        return parse_ossie_sql(text, dialect)
    skeleton, last, terms = [], 0, {}
    words = text_words(text)
    for i, span in enumerate(spans):
        # The call the ``FILTER``-ed term stands in as while the rest of its text parses.
        name = mint(f"filtered_{i}", taken=words)
        skeleton += [text[last:span.whole[0]], f"{name}()"]
        last = span.whole[1]
        terms[name] = span
    tree, problem = parse_ossie_sql("".join([*skeleton, text[last:]]), dialect)
    if tree is None:
        return None, problem
    for stand_in in [n for n in tree.find_all(exp.Anonymous) if n.name in terms and not n.expressions]:
        span = terms[stand_in.name]
        operand, problem = parse_slayer_reading(text[span.operand[0]:span.operand[1]], dialect)
        condition, problem_c = parse_slayer_reading(text[span.condition[0]:span.condition[1]], dialect)
        if operand is None or condition is None:
            return None, problem or problem_c
        written = exp.Filter(this=operand, expression=exp.Where(this=condition))
        tree = written if stand_in is tree else tree
        stand_in.replace(written)
    return tree, None


def is_agg_call(node: exp.Expr) -> bool:
    """Whether ``node`` is an ``AGG(…)`` call, in either sqlglot shape."""
    if _AGG_NODE is not None and isinstance(node, _AGG_NODE):
        return True
    return isinstance(node, exp.Anonymous) and node.name.upper() == "AGG"


def agg_arguments(call: exp.Expr) -> list[exp.Expr]:
    """The arguments of an ``AGG(…)`` call, in either sqlglot shape."""
    if isinstance(call, exp.Anonymous):
        return list(call.expressions)
    return [call.this] if call.this is not None else []


def agg_calls(tree: exp.Expr) -> Iterator[tuple[exp.Func, list[exp.Expr]]]:
    """Every ``AGG(…)`` call of ``tree`` with its arguments."""
    for node in tree.find_all(exp.Func):
        if is_agg_call(node):
            yield node, agg_arguments(node)


def agg_text(args: list[exp.Expr]) -> str:
    return f"AGG({', '.join(a.sql() for a in args)})"


def _single(args: list[exp.Expr]) -> exp.Expr | None:
    return args[0] if len(args) == 1 else None


def _agg_problem(args: list[exp.Expr], *, fields: dict[str, set[str]], dataset_metrics: dict[str, set[str]],
                 model_metrics: dict[str, str]) -> str | None:
    expected = "AGG takes a single dataset.metric reference to a dataset-scoped metric"
    arg = _single(args)
    if not isinstance(arg, exp.Column) or isinstance(arg.this, exp.Star) or arg.args.get("db"):
        return f"{agg_text(args)}: {expected}"
    name, table = arg.name.casefold(), arg.table.casefold()
    if not arg.table:
        if name in model_metrics:
            return f"AGG({arg.name}) names the model-scoped metric '{model_metrics[name]}'; {expected}"
        return f"AGG({arg.name}) is not qualified; {expected}"
    if table not in fields:
        return f"AGG({arg.table}.{arg.name}) references unknown dataset '{arg.table}'"
    if name in dataset_metrics.get(table, set()):
        return None
    if name in fields[table]:
        return f"AGG({arg.table}.{arg.name}) names a field, and fields are never measures; {expected}"
    return f"AGG({arg.table}.{arg.name}): '{arg.name}' is not a dataset-scoped metric of dataset '{arg.table}'"


def _agg_call_problem(call: exp.Expr, args: list[exp.Expr], *, fields: dict[str, set[str]],
                      dataset_metrics: dict[str, set[str]], model_metrics: dict[str, str]) -> str | None:
    message = _agg_problem(args, fields=fields, dataset_metrics=dataset_metrics, model_metrics=model_metrics)
    if message is None and isinstance(call.parent, exp.Filter):
        return f"{agg_text(args)} has a FILTER (WHERE ...) clause; AGG does not take one"
    return message


def source_measure(args: list[exp.Expr]) -> exp.Column | None:
    """The ``source.measure`` column of an ``AGG`` call's arguments when they are exactly that, else ``None``."""
    arg = _single(args)
    if (not isinstance(arg, exp.Column) or isinstance(arg.this, exp.Star) or arg.args.get("db")
            or arg.table.casefold() != _SOURCE or not arg.name):
        return None
    return arg


def distinct_source_agg(text: str | None) -> str | None:
    """The column of the first ``AGG(DISTINCT source.<column>)`` in portable ``text``, else ``None``."""
    tree, _ = parse_ossie_sql(text, PORTABLE_DIALECT) if text else (None, None)
    for _, args in agg_calls(tree) if tree is not None else ():
        inner = args[0].expressions if len(args) == 1 and isinstance(args[0], exp.Distinct) else []
        found = source_measure(list(inner))
        if found is not None:
            return found.name
    return None


def reads_source_measure(text: str | None) -> bool:
    """Whether portable ``text`` calls ``AGG(source.measure)``."""
    tree, _ = parse_ossie_sql(text, PORTABLE_DIALECT) if text else (None, None)
    return tree is not None and any(source_measure(args) is not None for _, args in agg_calls(tree))


def _source_agg_problem(call: exp.Expr, args: list[exp.Expr], *, field_names: set[str]) -> str | None:
    """Why an ``AGG`` call of a dataset-scoped metric is not ``AGG(source.measure)`` without ``FILTER`` (Ossie
    Metric Scoping, rule 7)."""
    if source_measure(args) is None:
        return f"{agg_text(args)}: AGG in a dataset-scoped metric takes a single source.measure reference"
    if _SOURCE in field_names:
        return (f"{agg_text(args)}: the dataset declares a field named 'source', which takes precedence over the "
                "source qualifier, so this dataset's metrics cannot refer to source measures")
    if isinstance(call.parent, exp.Filter):
        return f"{agg_text(args)} has a FILTER (WHERE ...) clause; AGG does not take one"
    return None


def _expression_agg_errors(e: _Expr, *, model: str, fields: dict[str, set[str]],
                           dataset_metrics: dict[str, set[str]], model_metrics: dict[str, str]) -> list[str]:
    if not e.portable:
        return []
    tree, _ = _shared_parse(e.text, e.dialect)
    if tree is None:
        return []
    calls = list(agg_calls(tree))
    if calls and e.kind == "field":
        return [f"[Scope] {agg_in_field_text(e.label(model))}"]
    out: list[str] = []
    for call, args in calls:
        if e.kind == "dataset_metric":
            message = _source_agg_problem(call, args, field_names=fields[e.dataset.casefold()])
            out += [f"[Scope] {e.label(model)}: {message}"] if message else []
            continue
        message = _agg_call_problem(call, args, fields=fields, dataset_metrics=dataset_metrics,
                                    model_metrics=model_metrics)
        out += [f"[Reference] {e.label(model)}: {message}"] if message else []
    return out


def _agg_rules(data: dict[str, Any], model: str) -> list[str]:
    fields: dict[str, set[str]] = {}
    dataset_metrics: dict[str, set[str]] = {}
    for d in data["datasets"]:
        fields.setdefault(d["name"].casefold(), set()).update(_field_names(d))
        dataset_metrics.setdefault(d["name"].casefold(), set()).update(n.casefold() for n in _names(d.get("metrics")))
    model_metrics = {n.casefold(): n for n in _names(data.get("metrics"))}
    out: list[str] = []
    for e in _all_expressions(data):
        out += _expression_agg_errors(e, model=model, fields=fields, dataset_metrics=dataset_metrics,
                                      model_metrics=model_metrics)
    return out


class _Scoping(BaseModel):
    """A dataset-scoped metric's references outside AGG: its qualifiers (each first part as written, nested-path
    readings excluded outside portable ``sql``), undeclared fields and whether it reads ``source.column``."""

    qualifiers: list[str] = []
    undeclared: list[str] = []
    uses_source: bool = False


def _scoped_references(tree: exp.Expr, *, portable: bool, dialect: str, names: set[str]) -> _Scoping:
    inside_agg = {id(c) for call, _ in agg_calls(tree) for c in call.find_all(exp.Column)} if portable else set()
    stars = (c for c in tree.find_all(exp.Column) if isinstance(c.this, exp.Star) and c.table)
    out = _Scoping()
    for col in (*columns(tree, dialect), *stars):
        if id(col) not in inside_agg:
            _scope_column([p.name for p in col.parts], out=out, portable=portable, names=names)
    return out


def _scope_column(parts: list[str], *, out: _Scoping, portable: bool, names: set[str]) -> None:
    first = parts[0].casefold() if parts else ""
    if len(parts) == 2 and first == _SOURCE:
        out.uses_source = True
    elif len(parts) > 1 and parts[0]:
        # Outside portable sql a declared field or ``source`` starts a nested path the dialect reads.
        if (portable or (first not in names and first != _SOURCE)) and parts[0] not in out.qualifiers:
            out.qualifiers.append(parts[0])
    elif parts and first not in names and parts[0] not in out.undeclared:
        out.undeclared.append(parts[0])


def _scoping_of(e: _Expr, names: set[str]) -> _Scoping | None:
    if e.kind != "dataset_metric" or e.opaque:
        return None
    tree, _ = _shared_parse(e.text, e.dialect)
    return _scoped_references(tree, portable=e.portable, dialect=e.dialect, names=names) if tree is not None else None


def _scope_prefix(e: _Expr, model: str) -> str:
    return f"Dataset-scoped metric '{e.dataset}.{e.name}' in model '{model}' ({e.dialect})"


def _metric_scoping(data: dict[str, Any], model: str) -> list[str]:
    out: list[str] = []
    declared = {d["name"]: _field_names(d) for d in data["datasets"]}
    for e in _all_expressions(data):
        found = _scoping_of(e, declared.get(e.dataset, set()))
        if found is None:
            continue
        prefix = f"[Scope] {_scope_prefix(e, model)}"
        if found.qualifiers and e.portable:
            out.append(f"{prefix} uses qualified reference(s) {', '.join(repr(q) for q in sorted(found.qualifiers))}. "
                       "A dataset-scoped metric references the dataset's fields by unqualified name and its source "
                       "columns as source.column; a metric reading another dataset belongs in the model metrics.")
        if found.undeclared:
            out.append(f"{prefix} references undeclared field(s) "
                       f"{', '.join(repr(n) for n in sorted(found.undeclared))}.")
        if found.uses_source and _SOURCE in declared.get(e.dataset, set()):
            out.append(f"{prefix} uses source.column, but dataset '{e.dataset}' declares a field named 'source', "
                       "which takes precedence over the source qualifier.")
    return out


def foreign_qualifiers(text: str, *, names: set[str]) -> list[str]:
    """The qualifiers a dataset-scoped metric's non-portable ``text`` (read as Ossie SQL) uses that are neither a
    declared field (``names``, case-folded) nor ``source``."""
    tree, _ = _shared_parse(text, PORTABLE_DIALECT)
    return _scoped_references(tree, portable=False, dialect=PORTABLE_DIALECT, names=names).qualifiers \
        if tree is not None else []


def nonportable_qualifiers(data: dict[str, Any]) -> dict[tuple[str, str], list[str]]:
    """Each dataset-scoped metric's non-portable-entry qualifiers that are neither a declared field nor ``source``,
    by ``(dataset, metric)``."""
    declared = {d["name"]: _field_names(d) for d in data["datasets"]}
    out: dict[tuple[str, str], list[str]] = {}
    for e in _all_expressions(data):
        found = None if e.portable else _scoping_of(e, declared.get(e.dataset, set()))
        if found is not None and found.qualifiers:
            held = out.setdefault((e.dataset, e.name), [])
            held += [q for q in found.qualifiers if q not in held]
    return out


#: Dialect tokens of languages other than SQL, which no check reads.
NON_SQL_DIALECTS = frozenset({"MDX", "TABLEAU", "MAQL", "SIGMA", "THOUGHTSPOT", "DAX"})


def validity_warnings(data: dict[str, Any]) -> list[str]:
    """Upstream's warnings for a valid document: dialect entries the check does not read (an ``OSSIE_SQL_2026`` entry
    is opaque) and dataset-scoped metric qualifiers in non-portable entries."""
    model = data["name"]
    datasets = {str(d["name"]).casefold() for d in data["datasets"]}
    unchecked: dict[str, int] = {}
    for e in _all_expressions(data):
        if not e.portable and e.dialect not in NON_SQL_DIALECTS and (e.opaque or e.dialect not in SQLGLOT_DIALECTS):
            unchecked[e.dialect] = unchecked.get(e.dialect, 0) + 1
    opaque = f" (an {PORTABLE_DIALECT} entry is opaque: only the top-level sql is portable)"
    out = [f"[SQL] Warning: dialect '{d}' is not checked{opaque if d == PORTABLE_DIALECT else ''}; {n} "
           f"expression{'s' if n != 1 else ''} not syntax-checked" for d, n in sorted(unchecked.items())]
    for (dataset, metric), qualifiers in nonportable_qualifiers(data).items():
        for qualifier in qualifiers:
            what = "a dataset this model declares" if qualifier.casefold() in datasets else (
                f"neither a declared field of dataset '{dataset}' nor a dataset this model declares")
            out.append(f"[Scope] Warning: Dataset-scoped metric '{dataset}.{metric}' in model '{model}' uses the "
                       f"qualified reference {qualifier!r}, which names {what}; its dialect is opaque, so it does not "
                       "fail the document.")
    return out


_ALIAS = "expected an expression, found an alias"
#: Vendor syntax the ``OSSIE_SQL_2026`` grammar has no rule for, by sqlglot node, with the construct each error names.
_NON_PORTABLE_NODES: tuple[tuple[type[exp.Expr], str], ...] = (
    (exp.Placeholder, "a '?' or ':name' parameter"), (exp.Parameter, "an '@name' parameter"),
    (exp.Escape, "LIKE ... ESCAPE"),
)


def _token_problem(text: str) -> str | None:
    """Vendor syntax only ``text``'s tokens show: sqlglot reads ``x::t``, ``ARRAY[…]`` and ``{…}`` as the function-call
    forms the grammar accepts."""
    try:
        kinds = {t.token_type for t in sqlglot.tokenize(text)}
    except (TokenError, RecursionError):
        return None
    if TokenType.DCOLON in kinds:
        return f"'::' casts are not part of {PORTABLE_DIALECT}; write CAST(x AS type)"
    if TokenType.L_BRACKET in kinds:
        return f"'[...]' arrays and subscripts are not part of {PORTABLE_DIALECT}"
    if TokenType.L_BRACE in kinds:
        return f"'{{...}}' literals are not part of {PORTABLE_DIALECT}"
    return None


_NO_CHAIN = "comparisons do not chain; parenthesize each comparison, as in (a = b) = c"
_PREDICATES = frozenset({TokenType.EQ, TokenType.NEQ, TokenType.LT, TokenType.LTE, TokenType.GT, TokenType.GTE,
                         TokenType.LIKE, TokenType.ILIKE, TokenType.IN, TokenType.BETWEEN, TokenType.IS})
_CLAUSE_ENDS = frozenset({TokenType.AND, TokenType.OR, TokenType.COMMA, TokenType.WHEN, TokenType.THEN,
                          TokenType.ELSE})
_GROUPS = {TokenType.L_PAREN: TokenType.R_PAREN, TokenType.CASE: TokenType.END}


def _group_end(tokens: list[Any], start: int, end: int) -> int | None:
    """The index of the token closing the group ``tokens[start]`` opens; None when it is unclosed."""
    opened, closer, depth = tokens[start].token_type, _GROUPS[tokens[start].token_type], 0
    for index in range(start, end):
        kind = tokens[index].token_type
        depth += (kind == opened) - (kind == closer)
        if depth == 0:
            return index
    return None


def _chains(tokens: list[Any], start: int, end: int) -> bool:
    """Whether a clause of ``tokens[start:end]`` holds two predicates outside parentheses and CASE; a clause ends at
    AND (not ``BETWEEN … AND``), OR, a comma, WHEN, THEN or ELSE (upstream's ``_tokens_chain_predicates``)."""
    predicates, between, index = 0, False, start
    while index < end:
        kind = tokens[index].token_type
        if kind in _GROUPS:
            close = _group_end(tokens, index, end)
            if close is None or _chains(tokens, index + 1, close):
                return close is not None
            index = close + 1
            continue
        predicates, between = _clause_step(kind, predicates=predicates, between=between)
        if predicates > 1:
            return True
        index += 1
    return False


def _clause_step(kind: Any, *, predicates: int, between: bool) -> tuple[int, bool]:
    """A clause's (predicate count, inside ``BETWEEN … AND``) after a token of ``kind``."""
    if kind == TokenType.AND and between:
        return predicates, False
    if kind in _CLAUSE_ENDS:
        return 0, False
    if kind in _PREDICATES:
        return predicates + 1, between or kind == TokenType.BETWEEN
    return predicates, between


def _chained_comparison(text: str) -> bool:
    try:
        tokens = sqlglot.tokenize(text)
    except (TokenError, RecursionError):
        return False
    return _chains(tokens, 0, len(tokens))


def _misplaced_star(tree: exp.Expr) -> bool:
    """Whether a ``*`` or ``t.*`` stands anywhere but as a function call's argument."""
    for star in tree.find_all(exp.Star):
        node = star.parent if isinstance(star.parent, exp.Column) else star
        if not isinstance(node.parent, exp.Func):
            return True
    return False


def portable_construct_problem(tree: exp.Expr, text: str | None = None) -> str | None:
    """Why a parsed ``OSSIE_SQL_2026`` expression (written as ``text``) uses a construct sqlglot reads but the language
    lacks, if it does."""
    problem = _token_problem(text) if text is not None else None
    if problem is not None:
        return problem
    for node_type, construct in _NON_PORTABLE_NODES:
        if tree.find(node_type) is not None:
            return f"{construct} is not part of {PORTABLE_DIALECT}"
    if _misplaced_star(tree):
        return "'*' is only valid as the argument of a function call, as in COUNT(*)"
    if tree.find(exp.Interval) is not None:
        return f"INTERVAL is not part of {PORTABLE_DIALECT}"
    if any(node.args.get("query") is None and not node.args.get("expressions") for node in tree.find_all(exp.In)):
        return "IN list must contain at least one value"
    if tree.find(exp.Alias) is not None:
        return _ALIAS
    if any(node.args.get("this") is None and not node.args.get("expressions") for node in tree.find_all(exp.Distinct)):
        return "DISTINCT requires an argument"
    if text is not None and _chained_comparison(text):
        return _NO_CHAIN
    return None


_NOT_A_QUERY = ("an expression is an aggregate or scalar expression over fields, not a query "
                "(expression_language.md, Not Supported in Expressions)")
#: How a root ``SELECT``'s argument is named as a clause, where its name does not read as one (upstream's table).
_CLAUSE_NAMES = {
    "with": "WITH", "with_": "WITH", "from": "FROM", "from_": "FROM", "joins": "JOIN", "group": "GROUP BY",
    "order": "ORDER BY", "distinct": "DISTINCT", "windows": "WINDOW", "laterals": "LATERAL VIEW",
    "cluster": "CLUSTER BY", "sort": "SORT BY", "distribute": "DISTRIBUTE BY", "hint": "hint", "locks": "locking",
}
_STATEMENT = "expected an expression, found a statement"


def _clause_name(arg: str) -> str:
    return _CLAUSE_NAMES.get(arg, arg.rstrip("_").replace("_", " ").upper())


def query_shape_problem(tree: exp.Expr) -> str | None:
    """Why a parsed portable expression is a query (upstream's ``query_shape_error``), if it is one."""
    if isinstance(tree, exp.SetOperation):
        return f"is a set operation ({tree.key.upper()}); {_NOT_A_QUERY}"
    if isinstance(tree, exp.Values):
        return f"is a VALUES list; {_NOT_A_QUERY}"
    inner = [tree]
    if isinstance(tree, exp.Select):
        clause = next((_clause_name(arg) for arg, value in tree.args.items() if value and arg != "expressions"), None)
        if clause is not None:
            return f"contains {'an' if clause[0] in 'AEIOU' else 'a'} {clause} clause; {_NOT_A_QUERY}"
        if len(tree.expressions) != 1:
            return (f"holds {len(tree.expressions)} expressions; an expression is one aggregate or scalar expression "
                    "over fields, not a projection list (expression_language.md, Not Supported in Expressions)")
        inner = list(tree.expressions)
    if any(node.find(exp.Query, exp.Values) is not None for node in inner):
        return ("contains a subquery; the expression language does not support subqueries "
                "(expression_language.md, Not Supported in Expressions)")
    return None


@lru_cache(maxsize=8192)
def _portable_syntax_problem(text: str) -> str | None:
    """Why ``text`` is not a valid ``OSSIE_SQL_2026`` expression, in upstream's order of checks."""
    tree, problem = _shared_parse(text, PORTABLE_DIALECT)
    if tree is None:
        if problem != _STATEMENT:
            return problem
        try:
            wrapped = sqlglot.parse_one(f"SELECT {text}")
        except (ParseError, TokenError, RecursionError):
            return problem
        return query_shape_problem(wrapped) or problem
    if isinstance(tree, exp.Select):
        return query_shape_problem(tree) or f"is written as a SELECT; {_NOT_A_QUERY}"
    wrapper = tree.parent
    if isinstance(wrapper, exp.Select) and not _bare_projection(wrapper):
        return query_shape_problem(wrapper)
    return portable_construct_problem(tree, text) or query_shape_problem(tree)


def portable_problem(text: str) -> str | None:
    """Why ``text`` is not a valid ``OSSIE_SQL_2026`` expression, if it is not."""
    return _portable_syntax_problem(text)


def _sql_syntax_of(e: _Expr, model: str) -> list[str]:
    if e.opaque:
        return []
    if e.portable:
        problem = _portable_syntax_problem(e.text)
    else:
        problem = _shared_parse(e.text, e.dialect)[1]
    return [f"[SQL] {e.label(model)}: {problem}"] if problem is not None else []


def _sql_syntax(data: dict[str, Any], model: str) -> list[str]:
    return [m for e in _all_expressions(data) for m in _sql_syntax_of(e, model)]


#: Aggregates of the expression language sqlglot's default reader parses as an unknown function.
_AGGREGATES_UNKNOWN_TO_SQLGLOT = frozenset({"APPROX_PERCENTILE"})
#: What sqlglot puts between a windowed call and its ``Window`` node.
_WINDOW_WRAPPERS = (exp.Filter, exp.WithinGroup, exp.IgnoreNulls, exp.RespectNulls)


def _bare_projection(tree: exp.Expr) -> bool:
    return (isinstance(tree, exp.Select) and len(tree.expressions) == 1 and not isinstance(tree.expressions[0], exp.Alias)
            and not any(value for key, value in tree.args.items() if key != "expressions"))


def _windowed_call(call: exp.Expr) -> bool:
    node = call
    while isinstance(node.parent, _WINDOW_WRAPPERS) and node.arg_key == "this":
        node = node.parent
    return isinstance(node.parent, exp.Window) and node.arg_key == "this"


def _aggregate_name(call: exp.AggFunc | exp.Anonymous) -> str | None:
    """The aggregate function ``call`` names; ``None`` for ``AGG`` or a call that is no aggregate."""
    if is_agg_call(call):
        return None
    if isinstance(call, exp.Anonymous):
        name = call.name.upper()
        return name if name in _AGGREGATES_UNKNOWN_TO_SQLGLOT else None
    return call.sql_name()


def unwindowed_aggregates(tree: exp.Expr) -> list[str]:
    """The aggregate functions ``tree`` calls without ``OVER``, each once in order; ``AGG`` and subqueries excluded."""
    names: list[str] = []
    for call in tree.find_all(exp.AggFunc, exp.Anonymous, bfs=False):
        name = _aggregate_name(call)
        if name is None:
            continue
        query = call.find_ancestor(exp.Select)
        if (query is not None and not (query is tree and _bare_projection(tree))) or _windowed_call(call):
            continue
        if name not in names:
            names.append(name)
    return names


def _field_aggregates(data: dict[str, Any], model: str) -> list[str]:
    out: list[str] = []
    for e in _all_expressions(data):
        if e.kind != "field" or not e.portable:
            continue
        tree, _ = _shared_parse(e.text, e.dialect)
        names = unwindowed_aggregates(tree) if tree is not None else []
        if names:
            out.append(f"[Scope] {e.label(model)} calls {', '.join(names)} without an OVER clause in a field "
                       "expression. A field expression is scalar, with no aggregations: add an OVER clause to make it "
                       "a window function, or define the aggregation as a metric.")
    return out


def _whole_semantic_errors(data: dict[str, Any]) -> list[str]:
    model = data["name"]
    return [*_unique_names(data, model), *_keys_and_references(data, model), *_agg_rules(data, model),
            *_metric_scoping(data, model), *_field_aggregates(data, model), *_sql_syntax(data, model)]


class Memo:
    """A bounded, thread-safe LRU of computed pieces by content key."""

    def __init__(self, size: int) -> None:
        self.size = size
        self._items: OrderedDict[Any, Any] = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key: Any) -> Any:
        with self._lock:
            found = self._items.get(key, MISSING)
            if found is not MISSING:
                self._items.move_to_end(key)
            return found

    def put(self, key: Any, value: Any) -> Any:
        with self._lock:
            self._items[key] = value
            self._items.move_to_end(key)
            while len(self._items) > self.size:
                self._items.popitem(last=False)
        return value


MISSING = object()
_DATASET_PIECES = Memo(8192)
_RELATIONSHIP_PIECES = Memo(8192)
#: A dataset's semantic errors, rule by rule: names, keys, AGG, metric scoping, field aggregates, SQL syntax.
DatasetPieces = tuple[tuple[str, ...], ...]


def content_key(node: Any) -> str:
    """``node``'s content as a memo key: equal keys only for equal values of equal types."""
    try:
        text = json.dumps(node, sort_keys=True, ensure_ascii=False, default=repr)
        if json.loads(text) == node:
            return text
    except (TypeError, ValueError):  # a key that is not a string, or a value JSON cannot hold
        pass
    return "\0" + repr(node)  # no JSON text starts with NUL


def dataset_pieces(dataset: dict[str, Any], *, model: str, key: str | None = None) -> DatasetPieces:
    """``dataset``'s semantic errors rule by rule, as if alone in model ``model``; kept by content."""
    memo_key = (model, key if key is not None else content_key(dataset))
    found = _DATASET_PIECES.get(memo_key)
    if found is not MISSING:
        return found
    alone = {"name": model, "datasets": [dataset]}
    pieces = (tuple(_unique_names(alone, model)), tuple(_dataset_keys(dataset, model)), tuple(_agg_rules(alone, model)),
              tuple(_metric_scoping(alone, model)), tuple(_field_aggregates(alone, model)),
              tuple(_sql_syntax(alone, model)))
    return _DATASET_PIECES.put(memo_key, pieces)


def _relationship_piece(rel: dict[str, Any], *, by_name: dict[str, dict[str, Any]], model: str) -> tuple[str, ...]:
    ends = tuple(sorted(_field_names(by_name[rel[e]])) if rel[e] in by_name else None for e in ("from", "to"))
    memo_key = (model, content_key(rel), content_key(ends))
    found = _RELATIONSHIP_PIECES.get(memo_key)
    if found is not MISSING:
        return found
    return _RELATIONSHIP_PIECES.put(memo_key, tuple(_relationship_references(rel, by_name=by_name, model=model)))


def _top_level_metric_errors(data: dict[str, Any], model: str) -> tuple[list[str], list[str]]:
    """The model-scoped metrics' AGG and SQL-syntax errors."""
    if not data.get("metrics"):
        return [], []
    fields: dict[str, set[str]] = {}
    dataset_metrics: dict[str, set[str]] = {}
    for d in data["datasets"]:
        fields.setdefault(d["name"].casefold(), set()).update(_field_names(d))
        dataset_metrics.setdefault(d["name"].casefold(), set()).update(n.casefold() for n in _names(d.get("metrics")))
    model_metrics = {n.casefold(): n for n in _names(data.get("metrics"))}
    agg: list[str] = []
    syntax: list[str] = []
    for m in data["metrics"]:
        for e in _expressions(m, "model_metric", ""):
            agg += _expression_agg_errors(e, model=model, fields=fields, dataset_metrics=dataset_metrics,
                                          model_metrics=model_metrics)
            syntax += _sql_syntax_of(e, model)
    return agg, syntax


def semantic_errors(data: dict[str, Any], *, keys: list[str] | None = None) -> list[str]:
    """Ossie's semantic errors of a schema-valid document (warnings excluded), composed of per-dataset and
    per-relationship pieces kept by content; ``keys``: each dataset's :func:`content_key`, when known."""
    datasets = data["datasets"]
    if len({str(d["name"]).casefold() for d in datasets}) != len(datasets):
        return _whole_semantic_errors(data)
    model = data["name"]
    pieces = [dataset_pieces(d, model=model, key=keys[i] if keys is not None else None)
              for i, d in enumerate(datasets)]
    by_name = {d["name"]: d for d in datasets}
    metric_agg, metric_syntax = _top_level_metric_errors(data, model)
    unique = [e for p in pieces for e in p[0]]
    unique += [f"[Unique] Duplicate metric name '{d}' in model '{model}'" for d in _duplicates(_names(data.get("metrics")))]
    unique += [f"[Unique] Duplicate relationship name '{d}' in model '{model}'"
               for d in _duplicates(_names(data.get("relationships")))]
    references = [e for p in pieces for e in p[1]]
    for rel in data.get("relationships") or []:
        references += _relationship_piece(rel, by_name=by_name, model=model)
    return [*unique, *references, *(e for p in pieces for e in p[2]), *metric_agg,
            *(e for p in pieces for e in p[3]), *(e for p in pieces for e in p[4]),
            *(e for p in pieces for e in p[5]), *metric_syntax]
