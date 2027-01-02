"""Quote SQL reserved words used as identifiers.

sqlglot's per-dialect ``Generator.RESERVED_KEYWORDS`` is empty for Postgres,
T-SQL, SQLite, ClickHouse, Snowflake, Databricks, Spark, and Oracle, so a
SLayer dataset / field / alias named after a reserved word (``grant``, ``order``,
``user``, ``select``, ...) is emitted BARE and produces syntactically-invalid
SQL (``syntax error at or near "grant"``). Table *names* are quoted; table
*aliases* and *qualifiers* were not.

This module is the single source of truth for the reserved-word set, consumed by
two mechanisms:

1. :func:`install_reserved_keywords` unions the set into every dialect generator
   SLayer targets, so sqlglot's ``identifier_sql`` quotes reserved-word
   identifiers built as AST (base FROM alias + qualifiers, cross-dataset CTEs,
   physical names) at emit time.
2. :func:`prequote_reserved_identifiers` token-quotes reserved qualifiers/leaves
   in a SLayer-generated string *before* it is re-parsed (``join_cond``,
   ``metric.filter_sql``, qualified WHERE, the first/last ranked subquery, and
   the pre-generator ``DatasetField.sql`` parses in ``field_expansion``). Emit-time
   quoting cannot help there because a bare reserved word fails at *parse* time.

NOTE: :func:`install_reserved_keywords` mutates sqlglot ``Generator`` classes
process-globally. This is deliberate and idempotent; the only observable effect
on unrelated in-process sqlglot use is strictly-more-correct quoting.
"""

from __future__ import annotations

from collections.abc import Iterable

import sqlglot
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.tokens import TokenType

# ANSI SQL:2016 + Postgres reserved words (lowercase). Curated to the
# "cannot be a bare identifier" set. Type-ish NON-reserved words that show up as
# real column names (date, time, timestamp, name, value, count, sum, id, text,
# number, ...) are intentionally EXCLUDED so we never quote a common column.
SLAYER_RESERVED_KEYWORDS: frozenset[str] = frozenset({
    "all", "alter", "analyse", "analyze", "and", "any", "array", "as", "asc",
    "asymmetric", "authorization", "between", "binary", "both", "case", "cast",
    "check", "collate", "collation", "column", "concurrently", "constraint",
    "create", "cross", "current_catalog", "current_date", "current_role",
    "current_time", "current_timestamp", "current_user", "default",
    "deferrable", "desc", "distinct", "do", "drop", "else", "end", "except",
    "false", "fetch", "for", "foreign", "freeze", "from", "full", "glob",
    "grant", "group", "having", "ilike", "in", "initially", "inner", "insert",
    "intersect", "into", "is", "isnull", "join", "lateral", "leading", "left",
    "like", "limit", "localtime", "localtimestamp", "natural", "not", "notnull",
    "null", "offset", "on", "only", "or", "order", "out", "outer", "overlaps",
    "partitioned_by", "placing", "primary", "qualify", "references", "regexp",
    "returning", "revoke", "right", "rlike", "rollback", "select",
    "session_user", "similar", "some", "symmetric", "table", "tablesample",
    "then", "to", "trailing", "true", "uncache", "union", "unique", "user",
    "using", "variadic", "verbose", "when", "where", "window", "with", "xor",
})

# Per sqlglot dialect: further words that fail there as a bare table alias, quoted for that dialect
# only (live-probed by the engines' integration suites; Snowflake's and Databricks' from their reserved-word lists).
DIALECT_RESERVED_KEYWORDS: dict[str, frozenset[str]] = {
    "sqlite": frozenset({
        "add", "autoincrement", "commit", "delete", "escape", "exists", "index", "nothing", "raise",
        "set", "transaction", "update", "values",
    }),
    "duckdb": frozenset({
        "anti", "asof", "at", "by", "describe", "pivot", "pivot_wider", "positional", "semi", "show",
        "summarize", "unpivot",
        # sqlglot's own, on some releases only from 30.20 on: every release quotes them.
        "asc_p", "check_p", "columns", "create_p", "desc_p", "end_p", "false_p", "generated", "group_p", "in_p",
        "lambda", "lateral_p", "map", "null_p", "pivot_longer", "struct", "true_p", "try_cast", "tuple", "unpack",
    }),
    "postgres": frozenset({"current_schema", "system_user"}),
    "redshift": frozenset({"databases", "unload", "within"}),
    "clickhouse": frozenset({"top"}),
    "bigquery": frozenset({"current_datetime", "match_recognize"}),
    "trino": frozenset({
        "cube", "current_schema", "grouping", "json_table", "recursive", "rollup", "unnest",
        # sqlglot's own, on some releases only from 30.20 on: every release quotes them.
        "auto", "current_path", "execute", "json_array", "json_exists", "json_object", "json_query",
        "json_serialize", "json_value", "listagg", "normalize", "skip", "trim", "uescape",
    }),
    "spark": frozenset({"anti", "current_path", "minus", "semi", "varbyte"}),
    "databricks": frozenset({"anti", "current_path", "mask", "minus", "semi"}),
    "presto": frozenset({"cube", "grouping", "normalize", "recursive", "rollup", "uescape", "unnest"}),
    "mysql": frozenset({
        "_armscii8", "_ascii", "_big5", "_binary", "_cp1250", "_cp1251", "_cp1256", "_cp1257", "_cp850",
        "_cp852", "_cp866", "_cp932", "_dec8", "_eucjpms", "_euckr", "_gb18030", "_gb2312", "_gbk",
        "_geostd8", "_greek", "_hebrew", "_hp8", "_keybcs2", "_koi8r", "_koi8u", "_latin1", "_latin2",
        "_latin5", "_latin7", "_macce", "_macroman", "_sjis", "_swe7", "_tis620", "_ucs2", "_ujis",
        "_utf16", "_utf16le", "_utf32", "_utf8", "_utf8mb3", "_utf8mb4",
        # MariaDB renders as ``mysql``; these it alone reserves.
        "delete_domain_id", "do_domain_ids", "ignore_domain_ids", "master_demote_to_replica",
        "master_demote_to_slave", "page_checksum", "parse_vcol_expr", "portion", "ref_system_id",
        "sql_after_gtids", "sql_before_gtids", "stats_auto_recalc", "stats_persistent", "stats_sample_pages",
        "vector",
    }),
    "tsql": frozenset({
        "add", "backup", "begin", "by", "cascade", "commit", "contains", "continue", "convert", "current",
        "cursor", "database", "deallocate", "declare", "delete", "double", "escape", "exec", "execute",
        "exists", "exit", "file", "function", "identity", "if", "index", "key", "kill", "merge", "of",
        "off", "open", "option", "over", "percent", "pivot", "plan", "print", "proc", "procedure", "read",
        "restore", "restrict", "return", "rule", "schema", "set", "system_user", "top", "transaction",
        "trigger", "truncate", "unpivot", "update", "use", "values", "varying", "view", "while",
    }),
    "snowflake": frozenset({
        "by", "connect", "current", "delete", "exists", "following", "minus", "nulls", "of", "row", "rows",
        "sample", "set", "start", "top", "trigger", "try_cast", "update", "values",
    }),
    "oracle": frozenset({
        "access", "add", "audit", "av_cache", "binary_double_infinity", "binary_double_nan", "binary_float_infinity",
        "binary_float_nan", "by", "char", "cluster", "comment", "compress", "connect", "connect_by_iscycle",
        "connect_by_isleaf", "connect_by_root", "current", "current_partset_key", "current_shard_key", "date",
        "dbtimezone", "decimal", "delete", "exclusive", "exists", "external", "file", "float", "hierarchies",
        "identified", "immediate", "increment", "index", "initial", "integer", "json_equal", "json_exists",
        "json_table", "json_textcontains", "jsontoxml", "level", "lock", "long", "maxextents", "minus", "mlslabel",
        "mode", "modify", "noaudit", "nocompress", "nowait", "number", "of", "offline", "online", "option",
        "ora_invoking_user", "ora_invoking_userid", "ora_invoking_xs_user", "ora_invoking_xs_user_guid", "pctfree",
        "prior", "public", "raw", "rename", "resource", "row", "rowid", "rownum", "rows", "session", "sessiontimezone",
        "set", "share", "size", "smallint", "start", "successful", "synonym", "sys_op_part_id", "sys_op_zone_id",
        "sysdate", "systimestamp", "trigger", "uid", "update", "validate", "validate_conversion", "values", "varchar",
        "varchar2", "view", "whenever", "xml2object", "xmlcast", "xmlcolattval", "xmlforest", "xmlroot", "xmlserialize",
        "xmltojson",
    }),
}


def install_reserved_keywords(sqlglot_names: Iterable[str]) -> None:
    """Idempotently union :data:`SLAYER_RESERVED_KEYWORDS` and the dialect's
    :data:`DIALECT_RESERVED_KEYWORDS` into the ``RESERVED_KEYWORDS`` of each
    named dialect's generator.

    Assigns a FRESH set per generator class so we never mutate sqlglot's shared
    base empty-set singleton (Postgres / T-SQL / SQLite / ... all inherit the
    same ``Generator.RESERVED_KEYWORDS`` object). Each dialect keeps its own
    native reserved words (union, not replace).
    """
    for name in sqlglot_names:
        gen_cls = Dialect.get_or_raise(name).generator_class
        gen_cls.RESERVED_KEYWORDS = set(gen_cls.RESERVED_KEYWORDS) | reserved_keywords_for(name)


def reserved_keywords_for(dialect: str) -> frozenset[str]:
    """The words SLayer quotes as identifiers in sqlglot ``dialect``."""
    return SLAYER_RESERVED_KEYWORDS | DIALECT_RESERVED_KEYWORDS.get(dialect, frozenset())


def _reserved_dot_edit(
    sql: str, toks: list, i: int, dialect: str
) -> tuple[int, int, str] | None:
    """Return the ``(start, end, quoted)`` edit for token ``i`` when it is a
    reserved word in QUALIFIER (``word.``) or LEAF (``.word``) position whose
    offsets map cleanly back to ``sql``; otherwise ``None``. Factored out of
    :func:`prequote_reserved_identifiers` to keep that function's cognitive
    complexity within the analysis budget."""
    tok = toks[i]
    if tok.text.lower() not in reserved_keywords_for(dialect):
        return None
    # Defensive: offsets must map back to the original text (Token.end is
    # inclusive). Skip anything that doesn't round-trip cleanly.
    if sql[tok.start:tok.end + 1] != tok.text:
        return None
    prev_tok = toks[i - 1] if i else None
    next_tok = toks[i + 1] if i + 1 < len(toks) else None
    adj_dot = (
        (prev_tok is not None and prev_tok.token_type == TokenType.DOT)
        or (next_tok is not None and next_tok.token_type == TokenType.DOT)
    )
    if not adj_dot:
        return None
    quoted = exp.Identifier(this=tok.text, quoted=True).sql(dialect=dialect)
    return (tok.start, tok.end, quoted)


def prequote_reserved_identifiers(sql: str, *, dialect: str) -> str:
    """Quote reserved-word identifiers sitting in QUALIFIER (``word.``) or LEAF
    (``.word``) position so a generated string embedding a bare reserved
    qualifier/leaf parses; MySQL's population ``VARIANCE`` / ``STD`` / ``STDDEV`` are spelled as such.

    Token-based (via ``sqlglot.tokenize``) so it is literal/comment/quoted-ident
    safe: a reserved word inside ``'...'`` / ``E'...'`` / ``$$...$$`` / ``--`` /
    ``/* */`` / an already-quoted identifier is a distinct token type and is
    never rewritten. Quotes for the PARSE ``dialect`` (some callers parse as
    postgres while the target is mysql/tsql/bigquery), and the resulting quoted
    identifier re-emits with the target dialect's quote char downstream.

    Does NOT mutate stored metadata — callers pass a copy of the SQL string, so
    metadata scans (e.g. ``_window_referenced_aliases`` over
    ``metric.filter_sql``) keep seeing the original unquoted text.

    Known limitation: only reserved words in QUALIFIER/LEAF (dot-adjacent)
    position are quoted. A physical column whose bare name is a *statement-initial*
    keyword (``grant``/``select``/``insert``/``create``/``drop``/...) referenced
    UNQUALIFIED inside a compound expression (``DatasetField.sql = "grant + 1"``) is not
    quoted here — sqlglot parses such a bare word as a statement even in
    expression context, and blindly quoting non-dot-adjacent reserved words would
    corrupt genuine keywords (``CASE``/``WHEN``/``AND``/...). The trivial form
    (``sql="grant"``) and the qualified form (``sql="t.grant + 1"`` → dot-adjacent)
    both work; only bare statement-keyword columns in expressions do not.
    """
    return prequote_reserved_identifiers_mapped(sql, dialect=dialect)[0]


#: MySQL's population statistics by the spellings sqlglot < 30.18 reads as sample ones (DEV-2468 lifts the pin).
_MYSQL_POPULATION_SPELLINGS = {"variance": "VAR_POP", "std": "STDDEV_POP", "stddev": "STDDEV_POP"}


def _mysql_population_edit(sql: str, toks: list, i: int, dialect: str) -> tuple[int, int, str] | None:
    """MySQL's ``VARIANCE(`` / ``STD(`` / ``STDDEV(`` respelled as the population call it is."""
    tok = toks[i]
    spelled = _MYSQL_POPULATION_SPELLINGS.get(tok.text.lower()) if dialect == "mysql" else None
    if spelled is None or tok.token_type != TokenType.VAR or sql[tok.start:tok.end + 1] != tok.text:
        return None
    after = toks[i + 1] if i + 1 < len(toks) else None
    before = toks[i - 1] if i else None
    if after is None or after.token_type != TokenType.L_PAREN or (before is not None and before.token_type == TokenType.DOT):
        return None
    return tok.start, tok.end, spelled


def prequote_reserved_identifiers_mapped(sql: str, *, dialect: str) -> tuple[str, list[int | None]]:
    """:func:`prequote_reserved_identifiers`, with each output character's offset in ``sql`` (``None``: an inserted
    quote)."""
    try:
        toks = sqlglot.tokenize(sql, dialect=dialect)
    except Exception:  # unsupported lexer construct — leave unchanged
        toks = []
    edits: list[tuple[int, int, str, list[int | None]]] = []
    for i in range(len(toks)):
        if (quote := _reserved_dot_edit(sql, toks, i, dialect)) is not None:
            start, end, replacement = quote
            edits.append((start, end, replacement, [None, *range(start, end + 1), None]))
        elif (spelling := _mysql_population_edit(sql, toks, i, dialect)) is not None:
            start, end, replacement = spelling
            edits.append((start, end, replacement, [min(start + k, end) for k in range(len(replacement))]))
    out: list[str] = []
    origin: list[int | None] = []
    pos = 0
    for start, end, replacement, mapped in sorted(edits):
        out += [sql[pos:start], replacement]
        origin += [*range(pos, start), *mapped]
        pos = end + 1
    out.append(sql[pos:])
    origin += range(pos, len(sql))
    return "".join(out), origin
