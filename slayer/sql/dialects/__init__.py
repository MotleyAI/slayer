"""SqlDialect registry: strict lookup by sqlglot name, lenient lookups by datasource type and SQLAlchemy backend."""

from __future__ import annotations

import functools
import re
from collections.abc import Callable, Iterable
from typing import Any

from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.generator import _DISPATCH_CACHE, Generator

from slayer.core.minting import mint
from slayer.sql.dialects.athena import AthenaDialect
from slayer.sql.dialects.base import BuilderPin, GeneratorPin, ParsePin, SqlDialect, install_explicit_nulls
from slayer.sql.dialects.bigquery import BigqueryDialect
from slayer.sql.dialects.clickhouse import ClickhouseDialect
from slayer.sql.dialects.databricks import DatabricksDialect
from slayer.sql.dialects.duckdb import DuckdbDialect
from slayer.sql.dialects.motherduck import MotherDuckDialect
from slayer.sql.dialects.mysql import MariadbDialect, MysqlDialect
from slayer.sql.dialects.oracle import OracleDialect
from slayer.sql.dialects.postgres import PostgresDialect
from slayer.sql.dialects.presto import PrestoDialect
from slayer.sql.dialects.redshift import RedshiftDialect
from slayer.sql.dialects.reflection import ReflectedColumn, ReflectedForeignKey, TableKeys
from slayer.sql.dialects.snowflake import SnowflakeDialect
from slayer.sql.dialects.spark import SparkDialect
from slayer.sql.dialects.sqlite import SqliteDialect
from slayer.sql.dialects.trino import TrinoDialect
from slayer.sql.dialects.tsql import TsqlDialect
from slayer.sql.reserved_keywords import install_reserved_keywords


__all__ = [
    "LIST_DATABASES",
    "UNTYPED_LIST_TYPES",
    "SqlDialect",
    "SqliteDialect",
    "PostgresDialect",
    "DuckdbDialect",
    "MysqlDialect",
    "MariadbDialect",
    "ClickhouseDialect",
    "TsqlDialect",
    "SnowflakeDialect",
    "BigqueryDialect",
    "RedshiftDialect",
    "TrinoDialect",
    "PrestoDialect",
    "AthenaDialect",
    "MotherDuckDialect",
    "DatabricksDialect",
    "SparkDialect",
    "OracleDialect",
    "ReflectedColumn",
    "ReflectedForeignKey",
    "TableKeys",
    "SQLGLOT_NAMES",
    "get_dialect",
    "dialect_for_ds_type",
    "tier1_dialects",
    "tier1_ds_types",
    "ossie_token",
    "build_sa_backend_registry",
    "dialect_for_sa_backend",
    "install_unquoted_name_rules",
    "install_select_needs_from",
    "install_generator_pins",
    "install_parser_pins",
    "install_tokenizer_pins",
]


_ALL_DIALECTS: tuple[SqlDialect, ...] = (
    SqliteDialect(),
    PostgresDialect(),
    DuckdbDialect(),
    MysqlDialect(),
    ClickhouseDialect(),
    TsqlDialect(),
    SnowflakeDialect(),
    BigqueryDialect(),
    RedshiftDialect(),
    TrinoDialect(),
    PrestoDialect(),
    DatabricksDialect(),
    SparkDialect(),
    OracleDialect(),
)


_BY_SQLGLOT_NAME: dict[str, SqlDialect] = {
    d.sqlglot_name: d for d in _ALL_DIALECTS
}

SQLGLOT_NAMES: tuple[str, ...] = tuple(_BY_SQLGLOT_NAME)


# Reached by ds-type only: they share a sqlglot name with a dialect above.
_DS_TYPE_ONLY_DIALECTS: tuple[SqlDialect, ...] = (MariadbDialect(), AthenaDialect(), MotherDuckDialect())

#: The databases with native lists, as refusals name them.
LIST_DATABASES: tuple[str, ...] = tuple(dict.fromkeys(
    d.database_name for d in (*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS) if d.native_lists))

#: Every dialect's untyped list types, whose element type ingestion reads from the data.
UNTYPED_LIST_TYPES: frozenset[str] = frozenset().union(
    *(d.untyped_list_types for d in (*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS)))

_BY_DS_TYPE: dict[str, SqlDialect] = {
    alias: d for d in (*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS) for alias in d.ds_type_aliases
}


def build_sa_backend_registry(dialects: Iterable[SqlDialect]) -> dict[str, SqlDialect]:
    """``{backend: dialect}`` over each dialect's ``sa_backend_names``; a backend declared twice raises."""
    registry: dict[str, SqlDialect] = {}
    for dialect in dialects:
        for backend in dialect.sa_backend_names:
            prior = registry.get(backend)
            if prior is not None:
                raise ValueError(
                    f"SQLAlchemy backend {backend!r} is declared by both "
                    f"{type(prior).__name__} and {type(dialect).__name__}"
                )
            registry[backend] = dialect
    return registry


_BY_SA_BACKEND = build_sa_backend_registry((*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS))
_UNDECLARED_BACKEND_DIALECT = SqlDialect()


def get_dialect(sqlglot_name: str) -> SqlDialect:
    """Strict lookup by sqlglot name; raises ``KeyError`` on unknown."""
    return _BY_SQLGLOT_NAME[sqlglot_name]


def dialect_for_ds_type(ds_type: str | None) -> SqlDialect:
    """Lenient lookup by datasource type; ``None``, empty and unknown types get Postgres."""
    return _BY_DS_TYPE.get(ds_type or "", _BY_SQLGLOT_NAME["postgres"])


def tier1_dialects() -> tuple[SqlDialect, ...]:
    """The dialect of each datasource type marked Tier-1, once each."""
    return tuple(d for d in (*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS) if d.tier1)


def tier1_ds_types() -> tuple[str, ...]:
    """Every name and alias of the Tier-1 datasource types, sorted."""
    return tuple(sorted(alias for d in tier1_dialects() for alias in d.ds_type_aliases))


def ossie_token(ds_type: str | None) -> str:
    """The Ossie dialect token of a datasource type's own SQL: its sqlglot name, upper-cased."""
    return dialect_for_ds_type(ds_type).ossie_token


def dialect_for_sa_backend(backend: str | None) -> SqlDialect:
    """The dialect declaring SQLAlchemy ``backend``; an undeclared one gets the Postgres-shaped base."""
    return _BY_SA_BACKEND.get(backend or "", _UNDECLARED_BACKEND_DIALECT)


_RULE_ATTR = "_slayer_unquoted_name"
_CanQuote = Callable[..., bool]


def _quoting_unreadable(can_quote: _CanQuote, rule: re.Pattern[str]) -> _CanQuote:
    @functools.wraps(can_quote)
    def wrapper(self: Dialect, identifier: exp.Identifier, identify: str | bool = "safe") -> bool:
        return can_quote(self, identifier, identify) or not rule.fullmatch(identifier.this)

    setattr(wrapper, _RULE_ATTR, rule)
    return wrapper


def install_unquoted_name_rules(dialects: Iterable[SqlDialect]) -> None:
    """Make each declaring dialect's sqlglot generator quote every name it cannot read unquoted; idempotent."""
    for dialect in dialects:
        rule = dialect.unquoted_name
        if rule is None:
            continue
        cls = type(Dialect.get_or_raise(dialect.sqlglot_name))
        can_quote = getattr(cls, "can_quote", None)
        if can_quote is None:
            raise RuntimeError(f"sqlglot dialect {cls.__name__} has no can_quote to install {dialect.sqlglot_name}'s "
                               f"unquoted-name rule on")
        if getattr(can_quote, _RULE_ATTR, None) is not rule:
            cls.can_quote = _quoting_unreadable(can_quote, rule)


_FROM_DUAL_ATTR = "_slayer_from_dual"
_SelectSql = Callable[[Generator, exp.Select], str]


def _reading_dual(select_sql: _SelectSql) -> _SelectSql:
    @functools.wraps(select_sql)
    def wrapper(self: Generator, expression: exp.Select) -> str:
        if expression.args.get("from_") is None:
            # Not bare dual (DUMMY) nor an unaliased `1` ("1"): either would capture an outer reference of that name.
            # SYS.DUAL: a CTE or local table named dual would capture a bare one.
            name = mint("one", taken={i.name for i in expression.root().find_all(exp.Identifier)})
            one_row = exp.select(exp.alias_("1", name, quoted=True)).from_("SYS.DUAL").subquery()
            expression = expression.from_(one_row)
        return select_sql(self, expression)

    setattr(wrapper, _FROM_DUAL_ATTR, True)
    return wrapper


def install_select_needs_from(dialects: Iterable[SqlDialect]) -> None:
    """Make each declaring dialect's sqlglot generator give a ``SELECT`` without a ``FROM`` one on ``dual``;
    idempotent."""
    for dialect in dialects:
        if not dialect.select_needs_from:
            continue
        gen = Dialect.get_or_raise(dialect.sqlglot_name).generator_class
        select_sql = gen.TRANSFORMS.get(exp.Select) or gen.select_sql
        if not getattr(select_sql, _FROM_DUAL_ATTR, False):
            gen.TRANSFORMS = {**gen.TRANSFORMS, exp.Select: _reading_dual(select_sql)}
            # sqlglot caches a generator's dispatch table at its first render; drop it so the new transform applies.
            _DISPATCH_CACHE.pop(gen, None)


_PIN_ATTR = "_slayer_pin"
_Render = Callable[[Generator, exp.Expr], str]


def _pinned(original: _Render, *, pin: GeneratorPin) -> _Render:
    @functools.wraps(original)
    def wrapper(self: Generator, expression: exp.Expr) -> str:
        return pin(self, expression, original)

    setattr(wrapper, _PIN_ATTR, pin)
    return wrapper


def _holds_pin(render: object, *, pin: object) -> bool:
    while render is not None:
        if getattr(render, _PIN_ATTR, None) is pin:
            return True
        render = getattr(render, "__wrapped__", None)
    return False


def _sqlglot_render(gen: type[Generator], *, node: type[exp.Expr]) -> _Render:
    """How ``gen`` renders ``node``, in sqlglot's own dispatch order."""
    render = gen.TRANSFORMS.get(node) or getattr(gen, f"{node.key}_sql", None)
    if render is None and issubclass(node, exp.Func):
        render = gen.function_fallback_sql
    if render is None and issubclass(node, exp.Property):
        render = gen.property_sql
    if render is None:
        raise RuntimeError(f"sqlglot's {gen.__name__} renders no {node.__name__} to pin")
    return render


#: A node of each kind whose pins call sqlglot's private generator helpers, rendered once at install.
_PIN_PROBES: dict[type[exp.Expr], exp.Expr] = {
    exp.Literal: exp.Literal.string("a'b\nc"), exp.Identifier: exp.to_identifier("a b", quoted=True)}


def install_generator_pins(dialects: Iterable[SqlDialect]) -> None:
    """Render each node a dialect pins through its pin on that dialect's sqlglot generator; idempotent."""
    for dialect in dialects:
        glot = Dialect.get_or_raise(dialect.sqlglot_name)
        gen = glot.generator_class
        for node, pin in dialect.generator_pins.items():
            original = _sqlglot_render(gen, node=node)
            if not _holds_pin(original, pin=pin):
                gen.TRANSFORMS = {**gen.TRANSFORMS, node: _pinned(original, pin=pin)}
                _DISPATCH_CACHE.pop(gen, None)
        try:
            for node in _PIN_PROBES.keys() & dialect.generator_pins.keys():
                glot.generator().sql(_PIN_PROBES[node])
        except AttributeError as exc:
            raise RuntimeError(f"a {dialect.sqlglot_name} generator pin relies on a missing sqlglot internal: {exc}") \
                from exc


def _built(builder: Callable[..., exp.Expr], *, pin: BuilderPin) -> Callable[..., exp.Expr]:
    # sqlglot calls a builder with ``(args)``, then on ``TypeError`` with ``(args, dialect=…)``: kwargs pass through.
    @functools.wraps(builder)
    def wrapper(args: list[Any], **kwargs: Any) -> exp.Expr:
        return pin(builder(args, **kwargs))

    setattr(wrapper, _PIN_ATTR, pin)
    return wrapper


def _parsed(parse: Callable[..., list[exp.Expr | None]], *, pin: ParsePin) -> Callable[..., list[exp.Expr | None]]:
    @functools.wraps(parse)
    def wrapper(self: Dialect, sql: str, **opts: Any) -> list[exp.Expr | None]:
        return pin(sql, lambda text: parse(self, text, **opts))

    setattr(wrapper, _PIN_ATTR, pin)
    return wrapper


def install_parser_pins(dialects: Iterable[SqlDialect]) -> None:
    """Build each call a dialect pins, and mark each parse it pins, through its pins on that dialect's sqlglot
    parser; idempotent."""
    for dialect in dialects:
        glot = type(Dialect.get_or_raise(dialect.sqlglot_name))
        parser = glot.parser_class
        for name, pin in dialect.builder_pins.items():
            builder = parser.FUNCTIONS.get(name)
            if builder is None:
                raise RuntimeError(f"sqlglot's {parser.__name__} builds no {name} to pin")
            if not _holds_pin(builder, pin=pin):
                parser.FUNCTIONS = {**parser.FUNCTIONS, name: _built(builder, pin=pin)}
        pin = type(dialect).parse_pin  # read off the class: through an instance it binds as a method
        if pin is not None and not _holds_pin(glot.parse, pin=pin):
            glot.parse = _parsed(glot.parse, pin=pin)


def install_tokenizer_pins(dialects: Iterable[SqlDialect]) -> None:
    """Make each dialect's sqlglot tokenizer read the escapes it declares inside a quoted name; idempotent."""
    for dialect in dialects:
        if not dialect.identifier_escapes:
            continue
        tokenizer = Dialect.get_or_raise(dialect.sqlglot_name).tokenizer_class
        if not hasattr(tokenizer, "IDENTIFIER_ESCAPES") or not hasattr(tokenizer, "_IDENTIFIER_ESCAPES"):
            raise RuntimeError(f"sqlglot's {tokenizer.__name__} has no identifier escapes to pin")
        missing = [e for e in dialect.identifier_escapes if e not in tokenizer.IDENTIFIER_ESCAPES]
        if missing:
            tokenizer.IDENTIFIER_ESCAPES = [*tokenizer.IDENTIFIER_ESCAPES, *missing]
            tokenizer._IDENTIFIER_ESCAPES = {*tokenizer._IDENTIFIER_ESCAPES, *missing}  # noqa: SLF001 — the set it reads


# Quote reserved-word identifiers in every dialect's emission; runs at import, idempotent.
install_reserved_keywords(SQLGLOT_NAMES)
install_unquoted_name_rules(_ALL_DIALECTS)
install_select_needs_from(_ALL_DIALECTS)
install_explicit_nulls([Generator, *(Dialect.get_or_raise(name).generator_class for name in SQLGLOT_NAMES)])
install_generator_pins(_ALL_DIALECTS)
install_parser_pins(_ALL_DIALECTS)
install_tokenizer_pins(_ALL_DIALECTS)
