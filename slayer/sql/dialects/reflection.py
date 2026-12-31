"""Table-structure reflection: typed results, type-string mapping and catalog-query helpers."""

from __future__ import annotations

import logging
import re
import string
import unicodedata
from collections.abc import Callable, Iterable, Mapping
from enum import Enum
from typing import Annotated, Any, Literal, Protocol, TypeVar

import sqlalchemy as sa
import sqlalchemy.dialects.mssql as _sqla_mssql
from pydantic import BaseModel, ConfigDict, Field, ValidatorFunctionWrapHandler, WrapValidator, model_validator
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType, finer_datatype

logger = logging.getLogger(__name__)

_T = TypeVar("_T")


class CatalogConnection(Protocol):
    """What a catalog read needs: one open connection that runs statements verbatim."""

    def exec_driver_sql(self, statement: str) -> Any: ...

    def rollback(self) -> None: ...


def _as_given(value: Any, handler: ValidatorFunctionWrapHandler) -> Any:
    return value if isinstance(value, str) else handler(value)


#: A live name in SQLAlchemy's spelling: a ``quoted_name`` (a lower-case Snowflake / Oracle name) keeps its flag.
LiveName = Annotated[str, WrapValidator(_as_given)]


def _quote_flag(name: object) -> bool:
    return getattr(name, "quote", None) is True


class SchemaLocation(BaseModel):
    """One schema, each part exactly one name in SQLAlchemy's spelling (a dot is part of it); an unset catalog is
    the connection's current one."""

    model_config = ConfigDict(frozen=True)

    name: LiveName
    catalog: LiveName | None = None
    # SQLAlchemy's ``quoted_name`` flags, so a quoted and a folded name stay apart.
    name_quoted: bool = False
    catalog_quoted: bool = False

    @model_validator(mode="before")
    @classmethod
    def _flags(cls, data: Any) -> Any:
        if isinstance(data, dict):
            return {"name_quoted": _quote_flag(data.get("name")),
                    "catalog_quoted": _quote_flag(data.get("catalog")), **data}
        return data


_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)


class LevelEquality(BaseModel):
    """How a database compares one level's names: exactly, ignoring the case of ASCII letters, after Unicode
    lower-casing, or by full case folding; ``ignore_accents`` also drops combining marks."""

    model_config = ConfigDict(frozen=True)

    rule: Literal["exact", "ascii", "lower", "fold"] = "exact"
    ignore_accents: bool = False

    def key(self, name: str) -> str:
        """``name``'s comparison key: two names are one exactly when their keys are equal."""
        text = str(name)
        if self.rule == "ascii":
            text = text.translate(_ASCII_LOWER)
        elif self.rule == "lower":
            text = text.lower()
        elif self.rule == "fold":
            text = text.casefold()
        if self.ignore_accents:
            text = "".join(c for c in unicodedata.normalize("NFD", text) if not unicodedata.combining(c))
        return text


_FOLD = LevelEquality(rule="fold")


class NameEquality(BaseModel):
    """How a database compares catalog, schema and table names (denoted names); a schema in
    ``case_insensitive_schemas`` (a BigQuery dataset) folds its own and its tables' names."""

    model_config = ConfigDict(frozen=True)

    catalogs: LevelEquality = LevelEquality()
    schemas: LevelEquality = LevelEquality()
    tables: LevelEquality = LevelEquality()
    case_insensitive_schemas: frozenset[str] = frozenset()

    @classmethod
    def uniform(cls, rule: Literal["exact", "ascii", "lower", "fold"]) -> NameEquality:
        """Every level compared by ``rule``."""
        level = LevelEquality(rule=rule)
        return cls(catalogs=level, schemas=level, tables=level)

    def _flagged(self, schema: str | None) -> bool:
        return schema is not None and _FOLD.key(schema) in {_FOLD.key(s) for s in self.case_insensitive_schemas}

    def catalog_key(self, name: str) -> str:
        return self.catalogs.key(name)

    def schema_key(self, name: str) -> str:
        return _FOLD.key(name) if self._flagged(name) else self.schemas.key(name)

    def table_key(self, name: str, *, schema: str | None) -> str:
        """``name``'s key as a table of ``schema`` (``None``: the connection default)."""
        return _FOLD.key(name) if self._flagged(schema) else self.tables.key(name)


class TableLocation(BaseModel):
    """One live table, its names in SQLAlchemy's spelling; an unset schema or catalog is the connection's current one."""

    model_config = ConfigDict(frozen=True)

    name: LiveName
    schema_name: LiveName | None = None
    catalog: LiveName | None = None

    @property
    def schema_location(self) -> SchemaLocation | None:
        """The table's schema; ``None``: the connection default."""
        if self.schema_name is None:
            return None
        return SchemaLocation(name=self.schema_name, catalog=self.catalog)


class ObjectListing(BaseModel):
    """The relations of one schema as the database lists them by kind (a name may repeat across kinds), in
    SQLAlchemy's spelling."""

    tables: list[LiveName] = Field(default_factory=list)
    views: list[LiveName] = Field(default_factory=list)
    materialized_views: list[LiveName] = Field(default_factory=list)


class ReflectedColumn(BaseModel):
    """One live column; ``db_type`` is set only where ``type`` is lossy (opaque, a list, exact-numeric, JSON or
    a zoned timestamp); ``element_type`` only for a list; ``type_name`` is the database's name for every type."""

    model_config = ConfigDict(frozen=True)

    name: str
    type: DataType
    element_type: DataType | None = None
    is_float: bool = False
    db_type: str | None = None
    comment: str | None = None
    type_name: str | None = None
    # SQLAlchemy's ``quoted_name`` flag on ``name`` (a lower-case Snowflake / Oracle name).
    quoted: bool = False
    #: The dialect's type holds an instant (BigQuery ``TIMESTAMP``, MySQL ``TIMESTAMP``, ClickHouse zoned ``DateTime``).
    instant: bool = False
    #: Whether the column admits NULL; ``None`` where the catalog read does not state it.
    nullable: bool | None = None

    @property
    def narrowed_type(self) -> DataType:
        """``type`` narrowed by the database's type name (``Decimal``, ``DateTimeTz``)."""
        if self.instant and self.type is DataType.DATETIME:
            return DataType.DATETIME_TZ
        return finer_datatype(self.type, self.db_type or self.type_name)


class ResultColumnType(BaseModel):
    """One result column's SLayer type and the database's name for it (``None`` when the driver names none)."""

    model_config = ConfigDict(frozen=True)

    type: DataType
    element_type: DataType | None = None
    db_type: str | None = None

    @property
    def lossy_db_type(self) -> str | None:
        """The type name a stored ``DatasetField.db_type`` keeps: only where ``type`` is lossy (opaque, a list or
        exact-numeric)."""
        if self.db_type is None:
            return None
        name = unwrap_clickhouse_wrapper_str(self.db_type)
        return name if self.type.is_opaque or self.type.is_list or is_exact_numeric_db_type(name) else None


class ReflectedForeignKey(BaseModel):
    columns: list[LiveName]
    referred_schema: str | None = None
    referred_table: LiveName
    referred_columns: list[LiveName]


class KeyReadFailure(BaseModel):
    """One key read that failed (``primary key``, ``foreign keys``, …) and its error."""

    read: str
    error: str


class TableKeyReadFailure(KeyReadFailure):
    """A failed key read of the table at ``location``."""

    location: TableLocation


class TableKeys(BaseModel):
    """A table's declared keys; ``unique_key_sets`` never repeats the primary key; ``failed_reads`` lists the
    reads that failed (their keys are missing)."""

    primary_key: list[LiveName] = Field(default_factory=list)
    foreign_keys: list[ReflectedForeignKey] = Field(default_factory=list)
    unique_key_sets: list[list[LiveName]] = Field(default_factory=list)
    failed_reads: list[KeyReadFailure] = Field(default_factory=list)


# --- Type names → DataType (one table for catalog strings, SQLAlchemy types and probes) ---

_TYPE_NAME_MAP = {
    "INTEGER": DataType.INTEGER,
    "INT": DataType.INTEGER,
    "BIGINT": DataType.INTEGER,
    "SMALLINT": DataType.INTEGER,
    "TINYINT": DataType.INTEGER,
    "MEDIUMINT": DataType.INTEGER,
    "HUGEINT": DataType.INTEGER,
    "SERIAL": DataType.INTEGER,
    "BIGSERIAL": DataType.INTEGER,
    "OID": DataType.INTEGER,
    "YEAR": DataType.INTEGER,
    "FLOAT": DataType.FLOAT,
    "REAL": DataType.FLOAT,
    "DOUBLE": DataType.FLOAT,
    "DOUBLE_PRECISION": DataType.FLOAT,
    "DOUBLE PRECISION": DataType.FLOAT,
    "MONEY": DataType.DECIMAL,
    "SMALLMONEY": DataType.DECIMAL,
    "VARCHAR": DataType.STRING,
    "CHAR": DataType.STRING,
    "TEXT": DataType.STRING,
    "STRING": DataType.STRING,
    "BOOLEAN": DataType.BOOLEAN,
    "BOOL": DataType.BOOLEAN,
    "BIT": DataType.BOOLEAN,  # T-SQL boolean
    "TIMESTAMP": DataType.DATETIME,
    "DATETIME": DataType.DATETIME,
    "TIMESTAMP WITHOUT TIME ZONE": DataType.DATETIME,
    "TIMESTAMP WITH TIME ZONE": DataType.DATETIME,
    "TIMESTAMP_NTZ": DataType.DATETIME,
    "TIMESTAMP_LTZ": DataType.DATETIME,
    "TIMESTAMP_TZ": DataType.DATETIME,
    "DATE": DataType.DATE,
    "TIME": DataType.TIME,
    "TIME64": DataType.TIME,
    "INTERVAL": DataType.STRING,  # no interval DataType; groupable as TEXT
    # ClickHouse
    "INT8": DataType.INTEGER,
    "INT16": DataType.INTEGER,
    "INT32": DataType.INTEGER,
    "INT64": DataType.INTEGER,
    "INT128": DataType.INTEGER,
    "INT256": DataType.INTEGER,
    "UINT8": DataType.INTEGER,
    "UINT16": DataType.INTEGER,
    "UINT32": DataType.INTEGER,
    "UINT64": DataType.INTEGER,
    "UINT128": DataType.INTEGER,
    "UINT256": DataType.INTEGER,
    "FLOAT32": DataType.FLOAT,
    "FLOAT64": DataType.FLOAT,
    "DATETIME64": DataType.DATETIME,
    "DATE32": DataType.DATE,
    # T-SQL
    "DATETIME2": DataType.DATETIME,
    "SMALLDATETIME": DataType.DATETIME,
    "DATETIMEOFFSET": DataType.DATETIME,
    "NVARCHAR": DataType.STRING,
    "NCHAR": DataType.STRING,
    "NTEXT": DataType.STRING,
    "ROWVERSION": DataType.STRING,  # 8-byte binary counter, not temporal
    "UUID": DataType.STRING,
    "JSONB": DataType.STRING,  # comparable, unlike generic JSON
}

# NUMERIC/DECIMAL are float-like only by scale.
_FLOAT_LIKE_TYPE_NAMES = frozenset({
    "FLOAT", "REAL", "DOUBLE", "DOUBLE_PRECISION", "DOUBLE PRECISION", "FLOAT32", "FLOAT64",
})

#: Exact numerics whose name has no DECIMAL / NUMERIC token (Oracle's and Snowflake's NUMBER among them).
_EXACT_NAMED_TYPE_NAMES = frozenset({"MONEY", "SMALLMONEY", "NUMBER", "DEC"})

# Types with no default btree/hash opclass (no GROUP BY / DISTINCT) → UNKNOWN.
# A small allow-list on purpose: unmapped-but-comparable types stay TEXT.
_OPAQUE_TYPE_NAMES = frozenset({
    "JSON",  # ``jsonb`` is groupable and deliberately absent
    "XML",
    "TXID_SNAPSHOT",
    # Geometric / spatial — none have a default btree/hash opclass
    "POINT", "LINE", "LSEG", "BOX", "PATH", "POLYGON", "CIRCLE",
    "GEOMETRY", "GEOGRAPHY", "RASTER",
    # Range types
    "INT4RANGE", "INT8RANGE", "NUMRANGE", "TSRANGE", "TSTZRANGE", "DATERANGE",
})

# List / struct / map spellings across DuckDB, Trino, ClickHouse, BigQuery and Postgres.
_CONTAINER_PREFIXES = ("ARRAY", "LIST", "STRUCT", "ROW", "MAP", "TUPLE", "NESTED")

CLICKHOUSE_WRAPPER_NAMES = frozenset({"NULLABLE", "LOWCARDINALITY"})
CLICKHOUSE_WRAPPER_MAX_DEPTH = 8


def clean_comment(value: str | None) -> str | None:
    """Normalize a DB comment: strip whitespace, empty → None."""
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def unwrap_clickhouse_wrapper_str(db_type: str) -> str:
    """Peel nested ``Nullable(...)``/``LowCardinality(...)`` wrapper text."""
    current = db_type.strip()
    for _ in range(CLICKHOUSE_WRAPPER_MAX_DEPTH):
        head, sep, _rest = current.partition("(")
        if not sep or head.strip().upper() not in CLICKHOUSE_WRAPPER_NAMES or not current.endswith(")"):
            return current
        current = current[len(head) + 1 : -1].strip()
    return current


def is_exact_numeric_db_type(db_type: str | None) -> bool:
    """Whether a raw DB type string is exact-numeric (DECIMAL/NUMERIC family, NUMBER or MONEY; wrappers and lists
    excluded)."""
    if not db_type or info_schema_list_element(db_type) is not None:
        return False
    token = db_type.split("(")[0].upper().strip()
    return "DECIMAL" in token or "NUMERIC" in token or token in _EXACT_NAMED_TYPE_NAMES


def parse_info_schema_is_float(data_type_str: str) -> bool:
    """Whether a NUMERIC/DECIMAL type string is float-like: scale > 0, or no scale given."""
    if "(" in data_type_str and "," in data_type_str:
        try:
            return int(data_type_str.split(",")[-1].rstrip(")").strip()) > 0
        except (ValueError, IndexError):
            return True
    return True


# Time-of-day base names and zone suffixes, each to whether it makes the type zoned.
_TIME_OF_DAY_BASES = {"TIME": False, "TIME64": False, "TIMETZ": True}
_TIME_ZONE_SUFFIXES = {"": False, "WITHOUT TIME ZONE": False, "WITH TIME ZONE": True}


def time_of_day_type(name: str) -> DataType | None:
    """``Time`` for a time-of-day type name without a time zone, ``Opaque`` for a zoned one, else ``None``."""
    head, paren, rest = name.strip().partition("(")
    if paren:
        precision, close, rest = rest.partition(")")
        if not close or not precision.strip().isdigit():
            return None
        base, suffix = head.strip().upper(), " ".join(rest.upper().split())
    else:
        base, _, suffix = " ".join(head.upper().split()).partition(" ")
    if base not in _TIME_OF_DAY_BASES or suffix not in _TIME_ZONE_SUFFIXES or (base == "TIMETZ" and suffix):
        return None
    zoned = _TIME_OF_DAY_BASES[base] or _TIME_ZONE_SUFFIXES[suffix]
    return DataType.OPAQUE if zoned else DataType.TIME


def _is_container_name(name: str) -> bool:
    if name.endswith("[]"):
        return True
    return re.split(r"[(<\s]", name, maxsplit=1)[0].upper() in _CONTAINER_PREFIXES


def info_schema_type(
    data_type_str: str, *, overrides: Mapping[str, DataType] | None = None,
) -> tuple[DataType, bool]:
    """``(DataType, is_float)`` of a type name; ``overrides`` (upper-case base names) win over the table."""
    name = unwrap_clickhouse_wrapper_str(data_type_str)
    base = name.split("(")[0].upper().strip()
    if overrides and base in overrides:
        return overrides[base], False
    if info_schema_list_element(name) is not None:
        return DataType.ARRAY, False
    if _is_container_name(name):
        return DataType.STRING, False
    if base in _OPAQUE_TYPE_NAMES:
        return DataType.OPAQUE, False
    time_of_day = time_of_day_type(name)
    if time_of_day is not None:
        return time_of_day, False
    mapped = _TYPE_NAME_MAP.get(base)
    if mapped is not None:
        return mapped, base in _FLOAT_LIKE_TYPE_NAMES
    if is_exact_numeric_db_type(base):
        is_float = parse_info_schema_is_float(name)
        return (DataType.FLOAT if is_float else DataType.INTEGER), is_float
    return next(((datatype, is_float) for fragments, datatype, is_float in _TYPE_NAME_FRAGMENTS
                 if any(fragment in base for fragment in fragments)), (DataType.STRING, False))


# An unmapped base name's type by the first fragment it contains: ``(fragments, type, is_float)``.
_TYPE_NAME_FRAGMENTS: tuple[tuple[tuple[str, ...], DataType, bool], ...] = (
    (("DOUBLE", "FLOAT", "REAL"), DataType.FLOAT, True),
    (("TIMESTAMP", "DATETIME"), DataType.DATETIME, False),
    (("INTERVAL",), DataType.STRING, False),
    (("INT",), DataType.INTEGER, False),
)


def info_schema_list_element(data_type_str: str | None) -> DataType | None:
    """The element type of a list type string (``T[]``, ``LIST(T)``, ``ARRAY(T)``), else ``None``; a nested list
    or record has ``UNKNOWN`` elements."""
    text = (data_type_str or "").strip()
    upper = text.upper()
    if upper == "ARRAY":  # an untyped list (Snowflake), or a catalog that names no element type
        return DataType.OPAQUE
    if upper.endswith("[]"):
        inner = text[:-2].strip()
    elif upper.startswith(("LIST(", "ARRAY(", "ARRAY<")) and upper.endswith((")", ">")):
        inner = text[min(i for i in (text.find("("), text.find("<")) if i >= 0) + 1:-1].strip()
    else:
        return None
    if info_schema_list_element(inner) is not None or inner.upper().startswith(("STRUCT", "MAP", "UNION", "ROW")):
        return DataType.OPAQUE
    return info_schema_type(unwrap_clickhouse_wrapper_str(inner))[0]


class ResultCellKind(str, Enum):
    """How a result column's cells are read: JSON text, a list of JSON texts, another list, or as the driver
    returns them."""

    JSON = "json"
    JSON_LIST = "json_list"
    LIST = "list"
    OTHER = "other"


def _list_inner(text: str) -> str | None:
    """A list type's element type text (``""`` for Snowflake's untyped ``ARRAY``), else ``None``."""
    upper = text.upper()
    if upper == "ARRAY":
        return ""
    if text.endswith("]"):
        open_at = text.rfind("[")
        element = text[:open_at].rstrip() if open_at >= 0 else ""
        size = text[open_at + 1:-1]
        if element and (not size or (size.isascii() and size.isdigit())):
            return element
    if upper.startswith(("LIST(", "ARRAY(", "ARRAY<")) and upper.endswith((")", ">")):
        return text[min(i for i in (text.find("("), text.find("<")) if i >= 0) + 1:-1].strip()
    return None


def _type_name_kind(name: str | None, *, json_types: frozenset[str]) -> ResultCellKind:
    if not name:
        return ResultCellKind.OTHER
    text = unwrap_clickhouse_wrapper_str(name)
    inner = _list_inner(text)
    if inner is not None:
        element = _type_name_kind(inner, json_types=json_types)
        is_json = element in (ResultCellKind.JSON, ResultCellKind.JSON_LIST)
        return ResultCellKind.JSON_LIST if is_json else ResultCellKind.LIST
    head = text.partition("(")[0].strip().upper()
    return ResultCellKind.JSON if head in json_types and head != "ARRAY" else ResultCellKind.OTHER


def result_cell_kind(result_type: ResultColumnType | None, *, json_types: frozenset[str]) -> ResultCellKind:
    """``result_type``'s cell kind; a JSON type is one of ``json_types`` in any case or wrapper, Snowflake's
    ``ARRAY`` a list."""
    if result_type is None:
        return ResultCellKind.OTHER
    kind = _type_name_kind(result_type.db_type, json_types=json_types)
    return ResultCellKind.LIST if kind is ResultCellKind.OTHER and result_type.type.is_list else kind


def result_column_type_of_name(
    name: str, *, overrides: Mapping[str, DataType] | None = None,
) -> ResultColumnType:
    """A probed column the database names ``name``."""
    element = info_schema_list_element(unwrap_clickhouse_wrapper_str(name))
    if element is not None:
        return ResultColumnType(type=DataType.ARRAY, element_type=element, db_type=name)
    return ResultColumnType(type=info_schema_type(name, overrides=overrides)[0], db_type=name)


def column_from_type_string(
    *, name: str, data_type: str | None, comment: str | None = None, overrides: Mapping[str, DataType] | None = None,
    zoned_types: frozenset[str] = frozenset(), json_types: frozenset[str] = frozenset(),
    instant: Callable[[str], bool] | None = None, nullable: bool | None = None,
) -> ReflectedColumn:
    """A column read from a catalog type string; ``db_type`` kept where ``DataType`` is lossy (opaque, a list,
    exact numerics, a JSON type in ``json_types``, a zoned timestamp in ``zoned_types``)."""
    unwrapped = unwrap_clickhouse_wrapper_str(data_type) if data_type else ""
    element = info_schema_list_element(unwrapped)
    if element is not None:
        return ReflectedColumn(
            name=name, type=DataType.ARRAY, element_type=element, db_type=unwrapped, comment=clean_comment(comment),
            type_name=unwrapped, nullable=nullable,
        )
    mapped, is_float = info_schema_type(unwrapped, overrides=overrides)
    word = unwrapped.split("(")[0].upper().strip()
    lossy = (mapped.is_opaque or is_exact_numeric_db_type(unwrapped) or word in json_types
             or unwrapped.upper() in zoned_types)
    return ReflectedColumn(
        name=name, type=mapped, is_float=is_float, db_type=unwrapped if lossy else None,
        comment=clean_comment(comment), type_name=unwrapped or None,
        instant=bool(unwrapped) and instant is not None and instant(unwrapped), nullable=nullable,
    )


# --- SQLAlchemy types → DataType ---

# Dedup set for unrecognized SA type warnings, keyed by upper-cased class name.
_logged_unmapped_sa_types: set[str] = set()

def _unwrap_clickhouse_wrappers(sa_type: sa.types.TypeEngine) -> sa.types.TypeEngine:
    """Peel nested ClickHouse Nullable/LowCardinality wrappers (as-is if no ``nested_type``)."""
    current = sa_type
    for _ in range(CLICKHOUSE_WRAPPER_MAX_DEPTH):
        if type(current).__name__.upper() not in CLICKHOUSE_WRAPPER_NAMES:
            return current
        inner = getattr(current, "nested_type", None)
        if inner is None:
            return current
        current = inner
    return current


def clickhouse_wraps_nullable(sa_type: sa.types.TypeEngine) -> bool:
    """A ClickHouse type is ``Nullable`` at some wrapper depth (``LowCardinality(Nullable(String))`` included)."""
    current = sa_type
    for _ in range(CLICKHOUSE_WRAPPER_MAX_DEPTH):
        name = type(current).__name__.upper()
        if name == "NULLABLE":
            return True
        inner = getattr(current, "nested_type", None)
        if name not in CLICKHOUSE_WRAPPER_NAMES or inner is None:
            return False
        current = inner
    return False


#: Element types that are records or containers: a list of them has opaque elements.
def is_untyped_sa_type(sa_type: sa.types.TypeEngine) -> bool:
    """A type the driver did not recognise (``NullType``), a ClickHouse wrapper around one included."""
    return isinstance(_unwrap_clickhouse_wrappers(sa_type), sa.types.NullType)


_OPAQUE_ELEMENT_TYPE_NAMES = frozenset({"STRUCT", "RECORD", "TUPLE", "MAP", "OBJECT", "VARIANT", "ROW", "JSON"})


def _sa_list_item(sa_type: sa.types.TypeEngine) -> tuple[bool, sa.types.TypeEngine | None]:
    """``(is a list, its item type)``; the item is ``None`` for an untyped (Snowflake semi-structured) list."""
    sa_type = _unwrap_clickhouse_wrappers(sa_type)
    if isinstance(sa_type, sa.ARRAY):
        dimensions = getattr(sa_type, "dimensions", None)
        return True, None if dimensions is not None and dimensions > 1 else sa_type.item_type
    if type(sa_type).__name__.upper() != "ARRAY":
        return False, None
    item = getattr(sa_type, "item_type", None)
    if item is not None:  # ClickHouse Array(T)
        return True, item
    return True, getattr(sa_type, "value_type", None)  # Snowflake ARRAY / ARRAY(T)


def _sa_element_type(item: sa.types.TypeEngine | None) -> DataType:
    """A list item's SLayer type: a scalar's own, ``UNKNOWN`` for a nested list, a record or no item type."""
    if item is None or _sa_list_item(item)[0]:
        return DataType.OPAQUE
    if type(_unwrap_clickhouse_wrappers(item)).__name__.upper() in _OPAQUE_ELEMENT_TYPE_NAMES:
        return DataType.OPAQUE
    return _sa_type_to_data_type(item)


def sa_data_types(sa_type: sa.types.TypeEngine) -> tuple[DataType, DataType | None]:
    """``(type, element type)`` of a SQLAlchemy type; the element type is set only for a list."""
    is_list, item = _sa_list_item(sa_type)
    if is_list:
        return DataType.ARRAY, _sa_element_type(item)
    return _sa_type_to_data_type(sa_type), None


def list_db_type(sa_type: sa.types.TypeEngine, *, sa_dialect: Any = None) -> str:
    """A list's raw database type with its element (``INTEGER[]``, ``ARRAY<STRING>``)."""
    unwrapped = _unwrap_clickhouse_wrappers(sa_type)
    if sa_dialect is not None:
        try:
            return unwrapped.compile(dialect=sa_dialect)
        except Exception:  # noqa: BLE001 — a type its dialect cannot spell keeps the generic form
            logger.debug("list type %r does not compile on %s", unwrapped, sa_dialect.name)
    item = _sa_list_item(unwrapped)[1]
    if item is None:
        return _raw_db_type_str(unwrapped) or "ARRAY"
    return f"{type(_unwrap_clickhouse_wrappers(item)).__name__.upper()}[]"


def _sa_class_type(sa_type: sa.types.TypeEngine) -> DataType | None:
    """The type a SQLAlchemy type's class settles before its name is read, else ``None``."""
    if _sa_list_item(sa_type)[0]:
        return DataType.ARRAY
    # mssql.TIMESTAMP is rowversion (binary), and its name collides with sa.TIMESTAMP.
    if isinstance(sa_type, _sqla_mssql.TIMESTAMP):
        return DataType.STRING
    # Any dialect's UUID, e.g. SQL Server UNIQUEIDENTIFIER.
    if isinstance(sa_type, sa.Uuid):
        return DataType.STRING
    if isinstance(sa_type, sa.Time):
        # SQLite's affinity reader passes a ``TIME(p)`` precision as ``timezone``.
        return DataType.OPAQUE if getattr(sa_type, "timezone", False) is True else DataType.TIME
    return None


def _sa_type_to_data_type(sa_type: sa.types.TypeEngine) -> DataType:
    sa_type = _unwrap_clickhouse_wrappers(sa_type)
    by_class = _sa_class_type(sa_type)
    if by_class is not None:
        return by_class
    type_name = type(sa_type).__name__.upper()
    type_str = str(sa_type).split("(")[0].upper().strip()
    if type_name in _CONTAINER_PREFIXES or _is_container_name(str(sa_type)):
        return DataType.STRING
    time_of_day = time_of_day_type(str(sa_type)) or time_of_day_type(type_name)
    if time_of_day is not None:
        return time_of_day
    if type_name in _OPAQUE_TYPE_NAMES or type_str in _OPAQUE_TYPE_NAMES:
        return DataType.OPAQUE
    mapped = _TYPE_NAME_MAP.get(type_name, _TYPE_NAME_MAP.get(type_str))
    if mapped is not None:
        return mapped
    if is_exact_numeric_db_type(type_name) or is_exact_numeric_db_type(type_str):
        return DataType.FLOAT if _sa_type_is_float(sa_type) else DataType.INTEGER
    if type_name not in _logged_unmapped_sa_types:
        _logged_unmapped_sa_types.add(type_name)
        logger.warning(
            "Unrecognized SQLAlchemy type %r (str=%r); falling back to "
            "DataType.STRING. Most unmapped types (bytea) are comparable and "
            "work as TEXT; add genuinely non-comparable ones to "
            "_OPAQUE_TYPE_NAMES and the rest to _TYPE_NAME_MAP.",
            type_name,
            str(sa_type),
        )
    return DataType.STRING


def _raw_db_type_str(sa_type: sa.types.TypeEngine, *, sa_dialect: Any = None) -> str | None:
    """Best-effort raw database type string for ``DatasetField.db_type``, spelled by ``sa_dialect`` when given (never raises)."""
    if sa_dialect is not None:
        try:
            compiled = str(sa_type.compile(dialect=sa_dialect)).strip()
        except Exception:  # noqa: BLE001 — a type its dialect cannot spell keeps the generic form
            logger.debug("type %r does not compile on %s", sa_type, sa_dialect.name)
            compiled = ""
        if compiled:
            return compiled
    try:
        text = str(sa_type).strip()
    except Exception:
        text = ""
    if text:
        return text
    name = type(sa_type).__name__
    return name or None


def _sa_type_is_exact_numeric(sa_type: sa.types.TypeEngine) -> bool:
    """Whether ``sa_type`` is an exact NUMERIC/DECIMAL database type."""
    sa_type = _unwrap_clickhouse_wrappers(sa_type)
    return is_exact_numeric_db_type(type(sa_type).__name__) or is_exact_numeric_db_type(str(sa_type))


def _sa_type_is_float(sa_type: sa.types.TypeEngine) -> bool:
    """Whether the type is float-like; NUMERIC/DECIMAL only when scale > 0 or unknown."""
    sa_type = _unwrap_clickhouse_wrappers(sa_type)
    type_name = type(sa_type).__name__.upper()
    if type_name in _FLOAT_LIKE_TYPE_NAMES:
        return True
    if is_exact_numeric_db_type(type_name):
        scale = getattr(sa_type, "scale", None)
        return scale is None or scale > 0
    type_str = str(sa_type).split("(")[0].upper().strip()
    if type_str in _FLOAT_LIKE_TYPE_NAMES:
        return True
    if is_exact_numeric_db_type(type_str):
        scale = getattr(sa_type, "scale", None)
        return scale is None or scale > 0
    return False


def _sa_type_is_json(sa_type: sa.types.TypeEngine, *, json_types: frozenset[str]) -> bool:
    """A type in the dialect's ``json_types`` (``json_value`` reads it natively)."""
    sa_type = _unwrap_clickhouse_wrappers(sa_type)
    return any(n.split("(")[0].strip().upper() in json_types for n in (type(sa_type).__name__, str(sa_type)))


def column_from_sa_type(
    *, name: str, sa_type: sa.types.TypeEngine, comment: str | None = None,
    zoned_types: frozenset[str] = frozenset(), json_types: frozenset[str] = frozenset(), sa_dialect: Any = None,
    instant: Callable[[str], bool] | None = None, nullable: bool | None = None,
) -> ReflectedColumn:
    """A column read through the Inspector; ``db_type`` kept only where ``DataType`` is lossy (opaque, a list,
    exact NUMERIC/DECIMAL, a JSON type in ``json_types``, a zoned timestamp in ``zoned_types``)."""
    data_type, element_type = sa_data_types(sa_type)
    if data_type is DataType.ARRAY:
        list_type = list_db_type(sa_type, sa_dialect=sa_dialect)
        return ReflectedColumn(
            name=name, type=data_type, element_type=element_type, db_type=list_type,
            comment=clean_comment(comment), type_name=list_type, quoted=getattr(name, "quote", None) is True,
            nullable=nullable,
        )
    type_name = _raw_db_type_str(_unwrap_clickhouse_wrappers(sa_type), sa_dialect=sa_dialect)
    lossy = data_type.is_opaque or _sa_type_is_exact_numeric(sa_type) or _sa_type_is_json(
        sa_type, json_types=json_types,
    ) or type(sa_type).__name__.upper() in zoned_types
    names = (type(_unwrap_clickhouse_wrappers(sa_type)).__name__, type_name or "")
    return ReflectedColumn(
        name=name, type=data_type, is_float=_sa_type_is_float(sa_type), db_type=type_name if lossy else None,
        comment=clean_comment(comment), type_name=type_name, quoted=getattr(name, "quote", None) is True,
        instant=instant is not None and any(instant(n) for n in names if n), nullable=nullable,
    )


def catalog_nullable(value: Any) -> bool | None:
    """A catalog's nullability cell (``YES`` / ``NO``, ``Y`` / ``N``, a boolean or 0/1) as ``nullable``; ``None`` for
    anything else."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return {0: False, 1: True}.get(value)
    if isinstance(value, str):
        return {"YES": True, "Y": True, "NO": False, "N": False}.get(value.strip().upper())
    return None


# --- Catalog queries ---


def col(name: str, owner: str | None = None) -> exp.Column:
    return exp.column(exp.to_identifier(name), table=exp.to_identifier(owner) if owner else None)


def eq_literal(target: Expression, value: str) -> exp.EQ:
    """``target = '<value>'`` with ``value`` as an escaped string literal."""
    return exp.EQ(this=target, expression=exp.Literal.string(value))


def call(name: str, *args: Expression) -> exp.Anonymous:
    return exp.Anonymous(this=name, expressions=list(args))


def relation(
    name: str, *, db: str | None = None, catalog: exp.Identifier | None = None, alias: str | None = None,
) -> exp.Table:
    return exp.Table(
        this=exp.to_identifier(name),
        db=exp.to_identifier(db) if db else None,
        catalog=catalog,
        alias=exp.TableAlias(this=exp.to_identifier(alias)) if alias else None,
    )


def table_function(name: str) -> exp.Table:
    """``FROM name()``."""
    return exp.Table(this=call(name))


def all_of(conditions: Iterable[Expression]) -> exp.Condition:
    return exp.and_(*conditions)


def info_schema_comments_query(
    *, comment_column: str, default_schema: Expression, location: TableLocation,
) -> exp.Select:
    """``(column_name, <comment_column>)`` from INFORMATION_SCHEMA; no schema scopes to ``default_schema``."""
    conditions = [
        eq_literal(col("table_name"), location.name),
        eq_literal(col("table_schema"), location.schema_name) if location.schema_name
        else exp.EQ(this=col("table_schema"), expression=default_schema),
    ]
    if location.catalog:
        conditions.append(eq_literal(col("table_catalog"), location.catalog))
    return (
        exp.select(col("column_name"), col(comment_column))
        .from_(relation("columns", db="information_schema"))
        .where(all_of(conditions))
    )


def fetch(connection: CatalogConnection | None, statement: Expression, *, dialect: str) -> list[tuple[Any, ...]]:
    """Run one catalog query verbatim (no bind parameters) on ``connection`` and return its rows."""
    if connection is None:
        raise ValueError("no connection to read the catalog with")
    sql = statement.sql(dialect=dialect, normalize_functions=False)
    return [tuple(row) for row in connection.exec_driver_sql(sql).fetchall()]


def recover(connection: CatalogConnection | None) -> None:
    """End a failed read's transaction so the next read on ``connection`` runs (Postgres aborts it)."""
    if connection is None:
        return
    try:
        connection.rollback()
    except Exception:  # noqa: BLE001 — the next read reports a dead connection itself
        logger.debug("Rolling back after a failed catalog read failed", exc_info=True)


def best_effort(
    read: Callable[[], _T], *, connection: CatalogConnection | None, default: _T, table: str, what: str,
) -> tuple[_T, KeyReadFailure | None]:
    """One key read and its failure; a failure is logged at WARNING and yields ``default`` (an unsupported read
    is quiet and no failure)."""
    try:
        return read(), None
    except NotImplementedError:
        logger.debug("Reading the %s of table %r is not supported here", what, table)
        return default, None
    except Exception as exc:  # noqa: BLE001 — a key read never sinks the table
        logger.warning("Reading the %s of table %r failed: %s", what, table, exc)
        recover(connection)
        return default, KeyReadFailure(read=what, error=str(exc) or type(exc).__name__)


def keys_of_reads(
    *, primary_key: tuple[list[str], KeyReadFailure | None],
    foreign_keys: tuple[list[ReflectedForeignKey], KeyReadFailure | None],
    unique_sets: Iterable[tuple[list[list[str]], KeyReadFailure | None]],
) -> TableKeys:
    """``TableKeys`` from :func:`best_effort` reads, listing each failed one."""
    sets = list(unique_sets)
    reads = [primary_key, foreign_keys, *sets]
    return TableKeys(
        primary_key=primary_key[0], foreign_keys=foreign_keys[0],
        unique_key_sets=without_primary_key(primary_key[0], [s for found, _ in sets for s in found]),
        failed_reads=[failure for _, failure in reads if failure is not None],
    )


def without_primary_key(primary_key: list[str], key_sets: list[list[str]]) -> list[list[str]]:
    """``key_sets`` without the primary key, each set once (a constraint and its backing index repeat it); a
    ``quoted_name`` is a different column from its folded twin."""
    def identity(names: list[str]) -> frozenset[tuple[str, bool]]:
        return frozenset((str(n), _quote_flag(n)) for n in names)

    seen = {identity(primary_key)}
    out: list[list[str]] = []
    for ks in key_sets:
        if identity(ks) not in seen:
            seen.add(identity(ks))
            out.append(ks)
    return out


# --- Inspector reads (the base hooks) ---


def inspector_column_names(columns: object) -> list[str] | None:
    """A reflected column list when every member is a non-empty name, else ``None``."""
    if isinstance(columns, list) and columns and all(isinstance(c, str) and c for c in columns):
        return list(columns)
    return None


def is_partial_index(index: dict) -> bool:
    """Whether a reflected index carries a filter predicate."""
    for key, value in (index.get("dialect_options") or {}).items():
        if not key.endswith("_where") or value is None:
            continue
        if isinstance(value, str):
            if value.strip():
                return True
            continue
        # Never bool() a non-string: ColumnElement.__bool__ raises.
        return True
    return False


def inspector_object_names(inspector: Any, *, accessor: str, schema: str | None) -> list[str]:
    """An optional ``get_*_names`` accessor's names; ``[]`` when the dialect lacks the kind, raises when reading it fails."""
    read = getattr(inspector, accessor, None)
    if read is None:
        return []
    try:
        return list(read(schema=schema) or [])
    except NotImplementedError:
        return []


def inspector_foreign_keys(inspector: Any, *, table: str, schema: str | None) -> list[ReflectedForeignKey]:
    out: list[ReflectedForeignKey] = []
    for fk in inspector.get_foreign_keys(table, schema=schema):
        columns = inspector_column_names(fk.get("constrained_columns"))
        referred = inspector_column_names(fk.get("referred_columns"))
        if columns and referred and fk.get("referred_table"):
            out.append(ReflectedForeignKey(
                columns=columns, referred_schema=fk.get("referred_schema"),
                referred_table=fk["referred_table"], referred_columns=referred,
            ))
    return out


def inspector_unique_constraints(inspector: Any, *, table: str, schema: str | None) -> list[list[str]]:
    sets = (inspector_column_names(uc.get("column_names")) for uc in inspector.get_unique_constraints(table, schema=schema))
    return [s for s in sets if s]


def inspector_unique_indexes(inspector: Any, *, table: str, schema: str | None) -> list[list[str]]:
    """Unique indexes constraining the whole table; an expression member reflects as None and rejects the set."""
    sets = (
        inspector_column_names(idx.get("column_names"))
        for idx in inspector.get_indexes(table, schema=schema)
        if idx.get("unique") and not is_partial_index(idx)
    )
    return [s for s in sets if s]
