"""Row definitions resolved for a datasource: the form each field runs (portable ``sql`` translated to the datasource's
own SQL through Mode B), the deprecated field ``sql`` converted, and the runtime readers a metric's ``source.x`` binds."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import Any, Literal

import hashlib
import re

import sqlglot
from pydantic import BaseModel, InstanceOf, ConfigDict
from sqlglot import exp
from sqlglot.expressions.core import Expression as SqlExpression

from slayer.core.enums import DataType
from slayer.core.errors import (
    AggInFieldError, FieldExpressionError, QueryTypeError, SlayerError, TimeLiteralError, VariableError,
)
from slayer.core.field_expression import (
    ExpressionObject, column_reading, dialect_entries, portable_text, running_form, unquoted_identifier,
)
from slayer.core.keys import (
    FieldKey, FieldSqlKey, Phase, TimePointCmpKey, display_token, value_type, walk_value_keys,
)
from slayer.core.minting import mint
from slayer.core.models import (
    DatasetField,
    FieldRole,
    SlayerDataset,
    declared_columns,
    is_source_qualifier as _is_source_qualifier,
    reader_base,
    source_reader,
)
from slayer.core.source_measures import MeasureRelation
from slayer.core.relationship_walker import dataset_field_element, dataset_field_type
from slayer.core.scope import DatasetScope
from slayer.core.syntax import (
    DottedRef, Ref, bind_variables, has_bindings, parse_bound_expr, parse_expr, string_variable_names,
    variable_names, walk_parsed,
)
from slayer.engine.binding import bind_expr
from slayer.engine.elaborate_env import check_numeric_arguments, resolve_time_points
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.engine.relationship_conditions import resolved_relationships
from slayer.sql.definitions import check_metric_forms, with_converted_sql
from slayer.sql.dialects import SqlDialect, dialect_for_ds_type, ossie_token
from slayer.sql.mode_a_variables import bind_mode_a
from slayer.sql.ossie_source import measure_relation_of
from slayer.sql.render.row_expr import render_row_expression
from slayer.sql.window_detect import holds_window

__all__ = [
    "ColumnTypes", "Reading", "check_metric_forms", "check_portable_fields", "needs_live_types",
    "portable_columns",
    "portable_native", "resolved_dataset", "source_reader",
]

#: A dataset's live source columns and their types, by name.
ColumnTypes = Mapping[str, DataType]


class Reading(BaseModel):
    """What a row definition is resolved under."""

    model_config = ConfigDict(frozen=True)

    #: ``live`` and the dataset's physical readers are all its source columns: a query-backed dataset's output
    #: columns. A definition reading any other column does not resolve, and one with no datatype is typed.
    closed: bool = False
    #: The values a portable expression's ``{var}`` binds as literals; ``None`` keeps each as written.
    variables: Mapping[str, Any] | None = None
    #: The clock a relative time point reads; ``None``: the host's.
    now: datetime | None = None
    #: The datasource's custom granularities.
    units: Mapping[str, Any] = {}


def _column_type(dataset: SlayerDataset, *, column: str, live: ColumnTypes) -> DataType:
    """A source column's type: its physical reader's declared type, else its live type, else ``Opaque``."""
    reader = next((c for c in dataset.fields if c.is_physical_reader and c.physical_name == column), None)
    if reader is not None and reader.datatype is not None:
        return reader.datatype
    found = live.get(column)
    if found is None:
        found = next((t for name, t in live.items() if name.casefold() == column.casefold()), None)
    return found if found is not None else DataType.OPAQUE


def _reader(
    dataset: SlayerDataset, *, name: str, column: str, quoted: bool, live: ColumnTypes, native: str | None = None,
) -> DatasetField:
    spelled = f'"{column}"' if quoted else column
    datatype = _column_type(dataset, column=column, live=live)
    declared = next((c for c in dataset.fields if c.is_physical_reader and c.physical_name == column), None)
    element = (declared.element_type if declared is not None else None) or DataType.OPAQUE
    return DatasetField.model_construct(
        name=name, expression=spelled, hidden=True, datatype=datatype,
        element_type=element if datatype is DataType.ARRAY else None,
    ).with_native(native or spelled)


def portable_columns(text: str, *, dataset: SlayerDataset) -> list[str]:
    """The source columns a portable definition reads: its bare names and ``source.x``."""
    try:
        parsed = parse_expr(text)
    except Exception:  # noqa: BLE001 — refused when the definition is resolved
        return []
    out = [n.name for n in walk_parsed(parsed) if isinstance(n, Ref)]
    out += [n.parts[1] for n in walk_parsed(parsed)
            if isinstance(n, DottedRef) and len(n.parts) == 2 and _is_source_qualifier(n.parts[0], dataset=dataset)]
    return out


def _metric_source_columns(dataset: SlayerDataset) -> list[tuple[str, bool, bool]]:
    """``(column, quoted, in AGG)`` for each ``source.column`` the dataset's metrics read."""
    out: list[tuple[str, bool, bool]] = []
    for metric in dataset.metrics:
        try:
            parsed = parse_expr(metric.text)
        except Exception:  # noqa: BLE001 — binding reports it
            continue
        out += [(n.parts[1], n.quoted_at(1), n.evaluated) for n in walk_parsed(parsed)
                if isinstance(n, DottedRef) and len(n.parts) == 2 and _is_source_qualifier(n.parts[0], dataset=dataset)]
    return out


def running_dialect(ds_type: str | None) -> SqlDialect:
    """The dialect a ``ds_type`` datasource runs its native SQL in."""
    return dialect_for_ds_type(ds_type)


def running_field(field: DatasetField, *, ds_type: str | None) -> DatasetField:
    """``field`` keeping only the form of its expression a ``ds_type`` datasource runs: its entry, else portable."""
    expression = field.expression
    if field.resolved or not isinstance(expression, ExpressionObject):
        return field
    entries = dialect_entries(expression, ossie_token(ds_type))
    form = expression.model_copy(update={"sql": None, "nonportable_dialects": entries} if entries
                                 else {"nonportable_dialects": []})
    return field.model_copy(update={"expression": form})


def needs_live_types(dataset: SlayerDataset, *, ds_type: str | None) -> bool:
    """Whether a portable definition or a metric of ``dataset`` reads a source column no physical reader declares."""
    token = ossie_token(ds_type)
    declared = {c.physical_name for c in dataset.fields if c.is_physical_reader}
    columns = [column for column, _, _ in _metric_source_columns(dataset)]
    for c in dataset.fields:
        if c.resolved or c.expression is None or dialect_entries(c.expression, token):
            continue
        text = portable_text(c.expression)
        if text is not None and unquoted_identifier(text) is None:
            columns += portable_columns(text, dataset=dataset)
    return any(col not in declared for col in columns)


def _mapped(node: Any, fn: Callable[[Any], Any | None], memo: dict[int, Any]) -> Any:
    """``node`` with each sub-node ``fn`` replaces (non-``None``) replaced."""
    if isinstance(node, tuple):
        return tuple(_mapped(item, fn, memo) for item in node)
    if not isinstance(node, BaseModel):
        return node
    if id(node) not in memo:
        replaced = fn(node)
        memo[id(node)] = replaced if replaced is not None else node.model_copy(
            update={f: _mapped(getattr(node, f), fn, memo) for f in type(node).model_fields})
    return memo[id(node)]


def _dotted(parts: Sequence[str]) -> SqlExpression:
    """A column reference spelled by ``parts`` (qualifiers then leaf)."""
    *quals, leaf = parts
    if len(quals) <= 3:
        names = dict(zip(("table", "db", "catalog"), reversed(quals)))
        return exp.column(leaf, **names)
    return exp.Dot.build([exp.column(quals[1], table=quals[0]), *(exp.to_identifier(p) for p in (*quals[2:], leaf))])


def _check_output_column(column: str, *, field: str, dataset: SlayerDataset, live: ColumnTypes) -> str:
    """The output column ``column``, read by ``field``, names, as ``live`` or a physical reader of ``dataset``
    spells it; refused when neither names it."""
    names = [*live, *(c.physical_name for c in dataset.fields if c.is_physical_reader and c.name != field)]
    found = column if column in names else next((n for n in names if n.casefold() == column.casefold()), None)
    if found is not None:
        return found
    raise FieldExpressionError(
        owner=f"Field {field!r}",
        reason=f"it reads {column!r}, which is no output column of query-backed dataset {dataset.name!r}.",
        suggestion="Read one of the dataset's output columns.")


class _Translation:
    """One portable definition's references, bound against ``dataset`` with its source columns as typed readers."""

    def __init__(self, *, dataset: SlayerDataset, live: ColumnTypes, field: str, closed: bool = False) -> None:
        self.dataset = dataset
        self.live = live
        self.field = field
        #: ``live`` and the dataset's physical readers are all its source columns: any other name is refused.
        self.closed = closed
        self.readers: dict[tuple[str, bool], DatasetField] = {}
        self._taken = declared_columns(dataset)

    def written(self, text: str) -> str:
        """``text`` with each reader's name, double-quoted or bare, as its source column is written."""
        columns = {r.name: (c, q) for (c, q), r in self.readers.items()}
        if not columns:
            return text
        names = "|".join(re.escape(n) for n in sorted(columns, key=len, reverse=True))
        pattern = re.compile(rf'"({names})"|(?<!\w)({names})(?!\w)')

        def column(m: re.Match[str]) -> str:
            spelled, quoted = columns[m.group(1) or m.group(2)]
            return '"' + spelled.replace('"', '""') + '"' if quoted else spelled
        return pattern.sub(column, text)

    def reader_ref(self, column: str, *, quoted: bool) -> Ref:
        key = (column, quoted)
        if self.closed and key not in self.readers:
            _check_output_column(column, field=self.field, dataset=self.dataset, live=self.live)
        if key not in self.readers:
            name = mint(f"column_{len(self.readers)}", taken=self._taken)
            self._taken.add(name)
            self.readers[key] = _reader(self.dataset, name=name, column=column, quoted=quoted, live=self.live)
        return Ref(name=self.readers[key].name)

    def rewrite(self, node: Any) -> Any | None:
        if isinstance(node, Ref):
            return self.reader_ref(node.name, quoted=node.quoted)
        if not isinstance(node, DottedRef):
            return None
        if len(node.parts) == 2 and _is_source_qualifier(node.parts[0], dataset=self.dataset):
            return self.reader_ref(node.parts[1], quoted=node.quoted_at(1))
        if len(node.parts) == 2 and node.parts[0] == self.dataset.name:
            return Ref(name=node.parts[1], quoted=node.quoted_at(1), evaluated=node.evaluated)
        return None

    def column(self, ref: FieldKey | FieldSqlKey) -> SqlExpression:
        leaf = ref.leaf if isinstance(ref, FieldKey) else ref.field_name
        reader = next((r for r in self.readers.values() if r.name == leaf), None)
        if not ref.path and reader is not None:
            return exp.column(exp.to_identifier(reader.physical_name, quoted=reader.physical_quoted))
        path = tuple(map(display_token, ref.path))
        if not path or path[0] == self.dataset.name:  # a path named like the dataset is spelled from the dataset
            path = (self.dataset.name, *path)
        return _dotted((*path, leaf))


class _Carried(BaseModel):
    """A portable definition's ``{var}`` placeholders carried through its translation: each stands as a number no
    other part of the text spells, and is written back into the native SQL as the placeholder it was. A variable
    read inside a string literal is bound first when its value is known: the string may be a time point."""

    text: str
    #: Each variable filling a whole ``IN`` list, as the value it stands as.
    lists: dict[str, Any]
    names: dict[int, str]

    @classmethod
    def of(cls, text: str, *, field: str, variables: Mapping[str, Any] | None = None) -> "_Carried | None":
        if not has_bindings(text):
            return None
        names = variable_names(text)
        missing = [n for n in names if variables is not None and n not in variables]
        if missing:
            raise VariableError(f"Undefined variable '{missing[0]}' in Field {field!r} expression: {text!r}. "
                                f"Available variables: {sorted(variables or {})}.")
        first = 918273645000
        while any(str(first + i) in text for i in range(len(names) + 1)):
            first += 1000
        stands: dict[str, Any] = {name: first + i for i, name in enumerate(names)}
        in_strings = string_variable_names(text)
        known = {n: variables[n] for n in in_strings if variables is not None}
        try:
            bound = bind_variables(text, {**stands, **known})
        except VariableError:
            raise
        except ValueError as exc:
            raise FieldExpressionError(owner=f"Field {field!r}", reason=str(exc)) from exc
        carried = {n: s for n, s in stands.items() if n not in known}
        return cls(text=bound, lists={n: [s] for n, s in carried.items()}, names={s: n for n, s in carried.items()})

    def restored(self, native: str) -> str:
        out = native.replace("{", "{{").replace("}", "}}")
        for stand, name in self.names.items():
            out = re.sub(rf"(?<![\d.]){stand}(?:\.0+)?(?![\d.])", "{" + name + "}", out)
        return out


class _BoundPortable(BaseModel):
    """A portable definition bound against its dataset, its source columns as typed readers."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    key: Any
    host: InstanceOf[SlayerDataset]
    peers: list[InstanceOf[SlayerDataset]]
    translation: Any


def _bound_portable(
    text: str, *, field: str, dataset: SlayerDataset, datasets: Sequence[SlayerDataset], ds_type: str | None,
    live: ColumnTypes, reading: Reading = Reading(), lists: Mapping[str, Any] | None = None,
) -> _BoundPortable:
    sql_dialect = dialect_for_ds_type(ds_type)
    translation = _Translation(dataset=dataset, live=live, field=field, closed=reading.closed)
    parsed = parse_bound_expr(text, lists) if lists else parse_expr(text)
    if any(isinstance(n, (Ref, DottedRef)) and n.evaluated for n in walk_parsed(parsed)):
        raise AggInFieldError(field=field)
    rewritten = _mapped(parsed, translation.rewrite, {})
    host = dataset.model_copy(update={"fields": [*dataset.fields, *translation.readers.values()]})
    peers = [host, *(d for d in datasets if d.name != dataset.name)]
    bundle = ResolvedSourceBundle(dialect=sql_dialect.sqlglot_name, datasource_type=ds_type, population=host,
                                  referenced_datasets=peers)
    try:
        key = bind_expr(rewritten, scope=DatasetScope(population=host), bundle=bundle).value_key
        if any(isinstance(k, TimePointCmpKey) for k in walk_value_keys(key)):
            key = resolve_time_points(
                key, field_type=dataset_field_type(dataset=host, datasets_by_name={d.name: d for d in peers}),
                now=reading.now or datetime.now(), units=reading.units)
    except QueryTypeError as e:
        raise e.reworded(translation.written) from e
    if key.phase is not Phase.ROW:
        raise FieldExpressionError(owner=f"Field {field!r}", reason=f"expression {text!r} is not row-level.",
                                   suggestion="Aggregate it in a metric instead.")
    return _BoundPortable(key=key, host=host, peers=peers, translation=translation)


def _checked_field_type(bound: _BoundPortable) -> Callable[[Any], DataType | None]:
    """The bound definition's field types, its number functions checked against them."""
    field_type = dataset_field_type(dataset=bound.host, datasets_by_name={d.name: d for d in bound.peers})
    check_numeric_arguments(bound.key, field_type=field_type)
    return field_type


def portable_native(
    text: str, *, field: str, dataset: SlayerDataset, datasets: Sequence[SlayerDataset], ds_type: str | None,
    live: ColumnTypes, reading: Reading = Reading(), lists: Mapping[str, Any] | None = None,
) -> str:
    """A portable definition as the datasource's own SQL: Mode B's meaning, source columns bare, fields by path;
    ``lists``: the value of each placeholder filling a whole ``IN`` list."""
    sql_dialect = dialect_for_ds_type(ds_type)
    bound = _bound_portable(text, field=field, dataset=dataset, datasets=datasets, ds_type=ds_type, live=live,
                            reading=reading, lists=lists)
    rendered = render_row_expression(
        key=bound.key, dialect=sql_dialect,
        resolve_field=bound.translation.column,
        field_type=_checked_field_type(bound),
        field_element=dataset_field_element(dataset=bound.host, datasets_by_name={d.name: d for d in bound.peers}),
    )
    return rendered.sql(dialect=sql_dialect.sqlglot_name)


def check_portable_fields(dataset: SlayerDataset, *, datasets: Sequence[SlayerDataset], ds_type: str | None) -> None:
    """Refuse a portable field definition whose number function reads a TEXT value its declared types show; one
    that does not bind yet is reported by the query reading it."""
    for field in dataset.fields:
        if field.resolved or field.load_warning is not None or field.expression is None:
            continue
        try:
            form = running_form(owner=f"Field {field.name!r}", expression=field.expression,
                                dialect=ossie_token(ds_type))
        except FieldExpressionError:  # its forms are ``check_forms``'s to refuse
            continue
        if form.native or unquoted_identifier(form.text) is not None:
            continue
        try:
            bound = _bound_portable(form.text, field=field.name, dataset=dataset, datasets=datasets, ds_type=ds_type,
                                    live={})
        except Exception:  # noqa: BLE001 — binding without live types; the query reading it reports the problem
            continue
        _checked_field_type(bound)


def _resolved_field(
    field: DatasetField, *, dataset: SlayerDataset, datasets: Sequence[SlayerDataset], ds_type: str | None,
    live: ColumnTypes, reading: Reading,
) -> DatasetField:
    if field.resolved or field.load_warning is not None or field.binding_error is not None:
        return field
    if field.expression is None:
        return field.with_native(None)
    form = running_form(owner=f"Field {field.name!r}", expression=field.expression, dialect=ossie_token(ds_type))
    if form.native:
        return field.with_native(form.text, windowed=holds_window(form.text, dialect=dialect_for_ds_type(ds_type).sqlglot_name))
    try:
        if (read := column_reading(form.text)) is not None:
            return _reading_column(field, column=read, dataset=dataset, ds_type=ds_type, live=live, reading=reading)
        return _reading_portable(field, text=form.text, dataset=dataset, datasets=datasets, ds_type=ds_type,
                                 live=live, reading=reading)
    except VariableError as exc:  # it reads a variable, or a field reading one, that has no value
        return field.with_binding_error(exc)
    except SlayerError as exc:  # a stored definition that cannot resolve fails only its readers
        return field.with_binding_error(_naming_field(exc, field=field.name))


def _reading_column(
    field: DatasetField, *, column: tuple[str, bool], dataset: SlayerDataset, ds_type: str | None, live: ColumnTypes,
    reading: Reading,
) -> DatasetField:
    """``field`` reading the one source ``column`` (name, quoted) its definition names."""
    name, quoted = column
    if reading.closed:
        try:
            name = _check_output_column(name, field=field.name, dataset=dataset, live=live)
        except FieldExpressionError as exc:
            return field.with_binding_error(exc)
        quoted = True  # a stage spells its output columns exactly
    read = exp.column(exp.to_identifier(name, quoted=True if quoted else None))
    return field.with_native(read.sql(dialect=dialect_for_ds_type(ds_type).sqlglot_name))


def _reading_portable(
    field: DatasetField, *, text: str, dataset: SlayerDataset, datasets: Sequence[SlayerDataset], ds_type: str | None,
    live: ColumnTypes, reading: Reading,
) -> DatasetField:
    """``field`` running portable ``text`` as the datasource's own SQL, its ``{var}`` bound under ``reading``."""
    dialect = dialect_for_ds_type(ds_type)
    carried = _Carried.of(text, field=field.name, variables=reading.variables)
    try:
        native = portable_native(carried.text if carried else text, field=field.name, dataset=dataset,
                                 datasets=datasets, ds_type=ds_type, live=live, reading=reading,
                                 lists=carried.lists if carried else None)
    except TimeLiteralError as exc:
        if carried is None or not any(str(stand) in str(exc) for stand in carried.names):
            raise
        return field  # a string holding a stand-in is judged as a time point once its variable has its value
    windowed = holds_window(native, dialect=dialect.sqlglot_name)
    if carried is not None:
        native = carried.restored(native)
        if reading.variables is not None:
            native = bind_mode_a(native, reading.variables, dialect=dialect, field=f"Field {field.name!r} expression")
    return field.with_native(native, windowed=windowed, states_nulls=True)


def _definition_type(
    field: DatasetField, *, dataset: SlayerDataset, datasets: Sequence[SlayerDataset], ds_type: str | None,
    live: ColumnTypes, reading: Reading,
) -> DataType | None:
    """The type ``field``'s portable definition evaluates to; ``None`` when it is not known yet."""
    if field.expression is None:
        return None
    try:
        form = running_form(owner=f"Field {field.name!r}", expression=field.expression, dialect=ossie_token(ds_type))
        if form.native:
            return None
        if (column := column_reading(form.text)) is not None:
            found = _column_type(dataset, column=column[0], live=live)
            return None if found.is_opaque else found
        carried = _Carried.of(form.text, field=field.name)
        bound = _bound_portable(carried.text if carried else form.text, field=field.name, dataset=dataset,
                                datasets=datasets, ds_type=ds_type, live=live, reading=reading,
                                lists=carried.lists if carried else None)
        found = value_type(bound.key, field_type=dataset_field_type(
            dataset=bound.host, datasets_by_name={d.name: d for d in bound.peers}))
    except Exception:  # noqa: BLE001 — a definition that does not bind is reported where it is resolved
        return None
    return None if found is None or found.is_opaque or found is DataType.ARRAY else found


def _typed_declarations(
    dataset: SlayerDataset, *, datasets: Sequence[SlayerDataset], ds_type: str | None, live: ColumnTypes,
    reading: Reading,
) -> SlayerDataset:
    """``dataset`` with each unresolved field declaring no datatype typed as its definition evaluates, a field
    another reads first."""
    pending = [f.name for f in dataset.fields if f.datatype is None and f.expression is not None and not f.resolved]
    progressed = True
    while pending and progressed:
        progressed = False
        for name in list(pending):
            field = next(f for f in dataset.fields if f.name == name)
            found = _definition_type(field, dataset=dataset, datasets=datasets, ds_type=ds_type, live=live,
                                     reading=reading)
            if found is None:
                continue
            fields = [f.model_copy(update={"datatype": found}) if f.name == name else f for f in dataset.fields]
            dataset = dataset.model_copy(update={"fields": fields})
            pending.remove(name)
            progressed = True
    return dataset


def _naming_field(exc: SlayerError, *, field: str) -> SlayerError:
    """``exc``, of its own type, its message naming the field whose definition raised it."""
    out = type(exc).__new__(type(exc))
    out.__dict__.update(exc.__dict__)
    out.args = (f"Field {field!r} cannot be resolved: {exc}",)
    return out


def _metric_readers(dataset: SlayerDataset, *, live: ColumnTypes, ds_type: str | None) -> list[DatasetField]:
    """A reader per ``source.column``: a quoted leaf exactly, an unquoted one as the datasource folds it; on a measure
    relation, a measure reader too per ``AGG(source.column)``."""
    dialect = dialect_for_ds_type(ds_type)
    measured = isinstance(measure_relation_of(dataset, dialect=dialect), MeasureRelation)
    taken = declared_columns(dataset) | {m.name for m in dataset.metrics if m.name is not None}
    out: dict[FieldRole, DatasetField] = {}
    for column, quoted, in_agg in _metric_source_columns(dataset):
        kinds: list[Literal["source", "measure"]] = ["source", "measure"] if in_agg and measured else ["source"]
        exact = column if quoted else dialect.unquoted_identifier(column)
        native = exp.column(exp.to_identifier(exact, quoted=True)).sql(dialect=dialect.sqlglot_name)
        for kind in kinds:
            role = FieldRole(kind=kind, column=column, quoted=quoted)
            if role in out:
                continue
            name = mint(reader_base(kind=kind, column=column, quoted=quoted), taken=taken)
            taken.add(name)
            out[role] = _reader(dataset, name=name, column=exact, quoted=True, live=live, native=native).with_role(role)
    return list(out.values())


def resolved_dataset(
    dataset: SlayerDataset, *, ds_type: str | None, datasets: Sequence[SlayerDataset], live: ColumnTypes,
    reading: Reading = Reading(),
) -> SlayerDataset:
    """``dataset`` as it runs on a datasource of ``ds_type``: each field carrying its native SQL, plus the readers its
    metrics' ``source.x`` bind; ``datasets`` are its peers, ``live`` its source columns' types."""
    dataset = with_converted_sql(dataset, ds_type=ds_type)
    check_metric_forms(dataset, ds_type=ds_type)
    if reading.closed:
        dataset = _typed_declarations(dataset, datasets=datasets, ds_type=ds_type, live=live, reading=reading)
    fields = [_resolved_field(c, dataset=dataset, datasets=datasets, ds_type=ds_type, live=live, reading=reading)
              for c in dataset.fields]
    readers = _metric_readers(dataset, live=live, ds_type=ds_type)
    fields = _filter_windows(fields, dataset=dataset.name, dialect=dialect_for_ds_type(ds_type).sqlglot_name,
                             taken=declared_columns(dataset) | {r.name for r in readers})
    return dataset.model_copy(update={"fields": [*fields, *readers], "relationships": resolved_relationships(
        dataset, peers=datasets, ds_type=ds_type)})


def _filter_windows(fields: list[DatasetField], *, dataset: str, dialect: str, taken: set[str]) -> list[DatasetField]:
    """Each window in a field's ``filter`` read as a windowed column of ``dataset``: a hidden field running it as
    written (the database's own NULL placement), the filter masking on that column."""
    extra: dict[str, DatasetField] = {}
    taken = set(taken)
    out: list[DatasetField] = []
    for field in fields:
        if not field.filter or not holds_window(field.filter, dialect=dialect):
            out.append(field)
            continue

        def column(node: SqlExpression) -> SqlExpression:
            if not isinstance(node, exp.Window):
                return node
            native = node.sql(dialect=dialect)
            if native not in extra:
                name = mint("window_" + hashlib.sha256(native.encode()).hexdigest()[:16], taken=taken)
                taken.add(name)
                extra[native] = DatasetField.model_construct(name=name, hidden=True).with_native(
                    native, windowed=True).with_role(FieldRole(kind="window"))
            return exp.column(extra[native].name, table=dataset)

        masked = sqlglot.parse_one(field.filter, dialect=dialect).transform(column)
        out.append(field.model_copy(update={"filter": masked.sql(dialect=dialect)}))
    return [*out, *extra.values()]
