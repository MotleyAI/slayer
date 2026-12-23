"""Live probe: every keyword an engine rejects as a bare table alias must be quoted for its dialect."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor

import sqlalchemy as sa
from sqlglot.dialects.dialect import Dialect

import slayer.sql.dialects  # noqa: F401  (installs the reserved-keyword patch)
from slayer.sql.dialects import get_dialect

# SQLite's keyword list (sqlite.org/lang_keywords.html); sqlglot's tokenizers miss several.
SQLITE_KEYWORDS = """
abort action add after all alter always analyze and as asc attach autoincrement before begin between by cascade
case cast check collate column commit conflict constraint create cross current current_date current_time
current_timestamp database default deferrable deferred delete desc detach distinct do drop each else end escape
except exclude exclusive exists explain fail filter first following for foreign from full generated glob group groups
having if ignore immediate in index indexed initially inner insert instead intersect into is isnull join key last
left like limit match materialized natural no not nothing notnull null nulls of offset on or order others outer over
partition plan pragma preceding primary query raise range recursive references regexp reindex release rename replace
restrict returning right rollback row rows savepoint select set table temp temporary then ties to transaction trigger
unbounded union unique update using vacuum values view virtual when where window with without
""".split()

# Published reserved-keyword lists of the engines with no keyword catalog to query.
SNOWFLAKE_KEYWORDS = """
all alter and any as asc between by case cast check connect constraint create cross current current_date current_role
current_time current_timestamp current_user delete desc distinct drop else exists false fetch following for foreign
from full grant group having in inner insert intersect into is join left like minus natural not null nulls of on or
order outer primary references regexp revoke right rlike row rows select set some start table then to top true union
unique update using values when where with
""".split()
BIGQUERY_KEYWORDS = """
all and any array as asc assert_rows_modified at between by case cast collate contains create cross cube current
default define desc distinct else end enum escape except exclude exists extract false fetch following for from full
group grouping groups hash having ignore in inner interval into is join lateral left like limit lookup merge natural
new no not null nulls of on or order outer over partition preceding proto range recursive respect right rollup
rows select set some struct tablesample then to treat true unbounded union unnest using when where window with within
""".split()

#: ``sql_keywords()`` of Spark 3.5.10 and 4.3.0, united.
SPARK_KEYWORDS = """
add after aggregate align all alter always analyze and anti any any_value apply approx archive array as asc asensitive
asof at atomic authorization auto begin bernoulli between bigint bin bin_distribute_ratio bin_end bin_start binary
binding boolean both bucket buckets by byte cache call called cascade case cast catalog catalogs cdc change changes
char character check clear close cluster clustered codegen collate collation collations collection column columns
comment commit compact compactions compensation compute concatenate condition constraint contains continue cost create
cross cube current current_database current_date current_path current_schema current_time current_timestamp
current_user cursor data database databases date date_add date_diff dateadd datediff day dayofyear days dbproperties
dec decimal declare default default_path defined definer delay delete delimited desc describe deterministic dfs
directories directory distance distinct distribute div do double drop else elseif end enforced error escape escaped
evolution exact except exchange exclude exclusive execute exists exit explain export extend extended external extract
false fetch fields fileformat filter first float flow following for foreign format formatted found from full function
functions generated geography geometry global grant group grouping handler having history hour hours identified
identifier identity if ignore ilike immediate import in include inclusive increment index indexes inner inpath input
inputformat insensitive insert int integer intersect interval into invoker is items iterate join json json_table key
keys language last lateral lazy leading leave left level like limit lines list load local localtime location lock
locks logical long loop macro map match_condition matched materialized max measure merge metrics microsecond
microseconds millisecond milliseconds minus minute minutes modifies month months msck name namespace namespaces
nanosecond nanoseconds natural nearest next no none norely not null nulls numeric of offset on only open option
options or order ordinality out outer outputformat over overlaps overlay overwrite partition partitioned partitions
path percent percentile_cont percentile_disc pivot placing position preceding primary principals procedure procedures
properties purge qualify quarter query range read reads real recordreader recordwriter recover recursion recursive
reduce references refresh rely rename repair repeat repeatable replace reset respect restrict return returns revoke
right role roles rollback rollup row rows scd schema schemas second seconds security select semi separated sequence
serde serdeproperties session_user set sets short show similarity single skewed smallint some sort sorted source
specific sql sqlexception sqlstate start statistics stored stratify stream streaming string struct substr substring
sync system system_path system_time system_version table tables tablesample target tblproperties terminated then time
timediff timestamp timestamp_ltz timestamp_ntz timestampadd timestampdiff tinyint to touch track trailing transaction
transactions transform trim true truncate try_cast type unarchive unbounded uncache uniform union unique unknown
unlock unnest unpivot unset until update use user using value values var varchar variable variant version view views
void watermark week weeks when where while width window with within without x year years zone
""".split()

_SQLGLOT_DIALECTS = (
    "postgres", "mysql", "duckdb", "bigquery", "redshift", "trino", "tsql", "snowflake", "sqlite", "clickhouse",
)


#: Oracle's own keyword catalog (needs a user that may read ``V$`` views).
ORACLE_KEYWORDS_SQL = "SELECT keyword FROM v$reserved_words"


def dialect_keywords(name: str) -> set[str]:
    """The keywords sqlglot's ``name`` dialect tokenizes or reserves, lower-cased."""
    dialect = Dialect.get_or_raise(name)
    return ({k.lower() for k in getattr(dialect.tokenizer_class, "KEYWORDS", {})}
            | {k.lower() for k in dialect.generator_class.RESERVED_KEYWORDS})


def keyword_universe(*extra: Iterable[str]) -> set[str]:
    """Every identifier-shaped keyword sqlglot knows, plus SQLite's and ``extra``."""
    words = set(SQLITE_KEYWORDS)
    for name in _SQLGLOT_DIALECTS:
        words |= dialect_keywords(name)
    for more in extra:
        words |= {w.lower() for w in more}
    return {w for w in words if w.isidentifier()}


#: The join probe's other alias: no database's keyword, so a probed word never collides with it.
_BASE = "alias_probe_base"


def unquoted_alias_failures(
    *, dialect: str, words: set[str], table: str, column: str, fails: Callable[[str], bool], workers: int = 1,
    alias_keyword: str = "AS ",
) -> list[str]:
    """Words ``dialect`` leaves bare (neither reserved nor quoted by its naming rule) that the engine rejects as a
    table alias or a join alias (``alias_keyword`` ``''`` where a table alias takes no ``AS``, as on Oracle)."""
    quoted = {k.lower() for k in Dialect.get_or_raise(dialect).generator_class.RESERVED_KEYWORDS}
    a = alias_keyword

    def rejected(word: str) -> bool:
        return fails(f"SELECT {word}.{column} FROM {table} {a}{word}") or fails(
            f"SELECT {_BASE}.{column} FROM {table} {a}{_BASE} LEFT JOIN {table} {a}{word} "
            f"ON {_BASE}.{column} = {word}.{column}"
        )

    reads_unquoted = get_dialect(dialect).reads_unquoted
    candidates = sorted(w for w in words - quoted if reads_unquoted(w))
    if workers == 1:
        verdicts = [rejected(w) for w in candidates]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            verdicts = list(pool.map(rejected, candidates))
    return [w for w, bad in zip(candidates, verdicts) if bad]


def sa_statement_fails(engine: sa.Engine) -> Callable[[str], bool]:
    """``fails`` over a SQLAlchemy engine: any database error counts as a rejection."""
    def fails(sql: str) -> bool:
        try:
            with engine.connect() as conn:
                conn.execute(sa.text(sql)).fetchall()
        except Exception:  # noqa: BLE001 — drivers differ; any error is a rejection
            return True
        return False
    return fails
