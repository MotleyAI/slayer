"""Shared identifier definitions and key display for SLayer references (single source
of truth). Depends only on ``slayer.core.keys`` so dataset/query validators avoid circular imports."""
from __future__ import annotations

from decimal import Decimal
from operator import attrgetter
from typing import Any, Callable, cast

from slayer.core.direction import spells_direction
from slayer.core.enums import GRANULARITY_NAMES
from slayer.core.granularity import CustomGranularity
from slayer.core.keys import (
    REGROUP_LEAF_PREFIX,
    AttachedKey,
    AS_OF,
    AsOfKey,
    FillMemberKey,
    RelativeGrainKey,
    KeyPath,
    display_token,
    MIRRORED_TIME_POINT_OP,
    spelled_key_field,
    AggregateKey,
    ArithmeticKey,
    ArrayLiteralKey,
    CastKey,
    FieldKey,
    FieldSqlKey,
    InKey,
    ListSetKey,
    LiteralKey,
    ScalarCallKey,
    SqlFragmentKey,
    StarKey,
    TimePointCmpKey,
    TimeTruncKey,
    TransformKey,
    VALUE_KEY_TYPES,
    WindowFrameSpec,
    WindowKey,
    field_leaf,
    ValueKey,
)

# The row-level ``ValueKey`` kinds an ``AggregateKey.source`` may take when it
# is a same-dataset scalar EXPRESSION rather than a field / star.
EXPRESSION_SOURCE_KINDS = (
    ArithmeticKey, ScalarCallKey, LiteralKey, TimeTruncKey, InKey, TimePointCmpKey, CastKey, ListSetKey,
)


# The pinned legacy key spelling: the historical Pydantic
# str/repr of every key kind, frozen as literals so emitted SQL aliases never
# move when Python field/class names do. Goldens pin the exact tokens.
_LegacyFields = tuple[tuple[str, Callable[[Any], Any]], ...]

_LEGACY_KEY_SPELLINGS: dict[type, tuple[str, _LegacyFields]] = {
    FieldKey: ("ColumnKey", (
        ("path", attrgetter("path")), ("leaf", attrgetter("leaf")),
    )),
    FieldSqlKey: ("ColumnSqlKey", (
        ("path", attrgetter("path")), ("model", attrgetter("model")),
        ("column_name", attrgetter("column_name")),
    )),
    TimeTruncKey: ("TimeTruncKey", (
        ("column", attrgetter("source")),
        ("granularity", lambda k: str(k.granularity)),
    )),
    StarKey: ("StarKey", (("path", attrgetter("path")),)),
    LiteralKey: ("LiteralKey", (("value", attrgetter("value")),)),
    AggregateKey: ("AggregateKey", (
        ("source", attrgetter("source")), ("agg", attrgetter("agg")),
        ("args", attrgetter("args")), ("kwargs", attrgetter("kwargs")),
        ("grain", attrgetter("locus")),
        ("partition_keys", lambda k: (
            None if k.partition_keys is None else k.partition_keys.keys
        )),
        ("filter", attrgetter("filter")),
        ("distinct", attrgetter("distinct")), ("order", attrgetter("order")),
        ("descending", attrgetter("descending")), ("nulls_first", attrgetter("nulls_first")),
    )),
    TransformKey: ("TransformKey", (
        ("op", attrgetter("op")), ("input", attrgetter("input")),
        ("args", attrgetter("args")), ("kwargs", lambda k: tuple(
            (n, str(v) if isinstance(v, CustomGranularity) else v) for n, v in k.kwargs
        )),
        ("partition_keys", lambda k: k.partition_keys.keys),
        ("time_key", attrgetter("time_key")),
    )),
    ArithmeticKey: ("ArithmeticKey", (
        ("op", attrgetter("op")), ("operands", attrgetter("operands")),
    )),
    ScalarCallKey: ("ScalarCallKey", (
        ("name", attrgetter("name")), ("args", attrgetter("args")),
    )),
    TimePointCmpKey: ("TimePointCmpKey", (
        ("op", attrgetter("op")), ("operand", attrgetter("operand")),
        ("point", attrgetter("point")), ("literal_on_left", attrgetter("literal_on_left")),
        ("whole_day", attrgetter("whole_day")),
    )),
    InKey: ("InKey", (
        ("column", attrgetter("column")), ("values", attrgetter("values")),
        ("negated", attrgetter("negated")),
    )),
    SqlFragmentKey: ("SqlFragmentKey", (
        ("template", attrgetter("template")), ("refs", attrgetter("refs")),
    )),
    CastKey: ("CastKey", (
        ("source", attrgetter("source")), ("type_text", attrgetter("type_text")),
        ("try_", attrgetter("try_")),
    )),
    ListSetKey: ("ListSetKey", (("source", attrgetter("source")),)),
    WindowKey: ("WindowKey", (
        ("function", attrgetter("function")), ("args", attrgetter("args")), ("filter", attrgetter("filter")),
        ("partition", attrgetter("partition")), ("order", attrgetter("order")),
        ("descending", attrgetter("descending")), ("nulls_first", attrgetter("nulls_first")),
        ("frame", attrgetter("frame")), ("anchor", attrgetter("anchor")),
    )),
}


def _legacy_value_spelling(value: Any) -> str:
    if type(value) in _LEGACY_KEY_SPELLINGS:
        return legacy_key_repr(value)
    if isinstance(value, tuple):
        inner = [_legacy_value_spelling(x) for x in value]
        if len(inner) == 1:
            return f"({inner[0]},)"
        return "(" + ", ".join(inner) + ")"
    if isinstance(value, frozenset):
        if not value:
            return "frozenset()"
        return (
            "frozenset({"
            + ", ".join(sorted(_legacy_value_spelling(x) for x in value))
            + "})"
        )
    return repr(value)


def _legacy_key_fields(key: Any) -> tuple[str, list[tuple[str, str]]]:
    spelled_cls, fields = _LEGACY_KEY_SPELLINGS[type(key)]
    return spelled_cls, [
        (name, _legacy_value_spelling(get(key))) for name, get in fields
        if spelled_key_field(name, get(key))
    ]


def legacy_class_name(cls: type) -> str:
    """The pinned class spelling of a key kind; any other class its own name."""
    spelled = _LEGACY_KEY_SPELLINGS.get(cls)
    return spelled[0] if spelled is not None else cls.__name__


def legacy_key_repr(key: Any) -> str:
    """``repr``-position spelling: ``ClassName(field=..., ...)``."""
    spelled_cls, fields = _legacy_key_fields(key)
    return spelled_cls + "(" + ", ".join(f"{n}={v}" for n, v in fields) + ")"


def dotted_key_display(pk: ValueKey) -> str:
    """Human-readable dotted path for a key in error messages."""
    if isinstance(pk, (TimeTruncKey, ListSetKey)):
        return dotted_key_display(pk.source)
    return key_display(pk)


def _scalar_display(value: Any) -> str:
    if isinstance(value, str):
        return f"'{value}'"
    if value is None:
        return "NULL"
    if isinstance(value, Decimal):
        return _decimal_to_plain_str(value)
    return str(value)


def _arg_display(value: Any) -> str:
    if isinstance(value, ArrayLiteralKey) or type(value) in _LEGACY_KEY_SPELLINGS:
        return key_display(value)
    return _scalar_display(value)


def _grain_display_list(keys: Any) -> str:
    return "[" + ", ".join(sorted(key_display(k) for k in keys)) + "]"


def _call_display(name: str, args: list[str]) -> str:
    return f"{name}({', '.join(args)})"


def _aggregate_display(key: AggregateKey) -> str:
    args = [key_display(key.source), *(_arg_display(a) for a in key.args)]
    args.extend(f"{k}={_arg_display(v)}" for k, v in key.kwargs)
    if (grain := key.written_grain) is not None:
        args.append(f"partition_by={_grain_display_list(grain)}")
    text = _call_display(key.agg, args)
    if key.distinct or key.order:
        order = ", ".join(f"{key_display(o)}{' DESC' if d else ''} NULLS {'FIRST' if n else 'LAST'}"
                          for o, d, n in zip(key.order, key.descending, key.nulls_first))
        text = f"{key.agg}({'DISTINCT ' if key.distinct else ''}{', '.join(args)}{f' ORDER BY {order}' if order else ''})"
    return text if key.filter is None else f"{text} FILTER (WHERE {key_display(key.filter)})"


def _transform_display(key: TransformKey) -> str:
    kwargs = list(key.kwargs)
    if key.order:
        items = ", ".join(f"{'desc' if d else 'asc'}({key_display(o)})" for o, d in zip(key.operands, key.descending))
        args = [f"order_by=[{items}]"]
    else:
        args = [key_display(key.input)]
        if key.descending and spells_direction(op=key.op, descending=key.descending[0]):
            kwargs = sorted([*kwargs, ("direction", "desc" if key.descending[0] else "asc")], key=lambda kv: kv[0])
    args.extend(_scalar_display(a) for a in key.args)
    args.extend(f"{k}={_scalar_display(v)}" for k, v in kwargs)
    if key.partition_keys:
        args.append(f"partition_by={_grain_display_list(key.partition_keys)}")
    return _call_display(key.op, args)


def _frame_display(frame: WindowFrameSpec) -> str:
    def bound(b: tuple) -> str:
        kind, offset = b
        return kind.upper() if offset is None else f"{_scalar_display(offset)} {kind.upper()}"

    if frame.end is None:
        return f"{frame.unit.upper()} {bound(frame.start)}"
    return f"{frame.unit.upper()} BETWEEN {bound(frame.start)} AND {bound(frame.end)}"


def window_display(key: WindowKey) -> str:
    """``key`` as Mode B writes it, each order item's NULL placement stated."""
    args = ", ".join("*" if isinstance(a, StarKey) else key_display(a) for a in key.args)
    name = "COUNT" if key.function == "count_distinct" else key.function.upper()
    head = f"{name}({'DISTINCT ' if key.function == 'count_distinct' else ''}{args})"
    if key.filter is not None:
        head += f" FILTER (WHERE {key_display(key.filter)})"
    spec: list[str] = []
    if key.partition:
        spec.append("PARTITION BY " + ", ".join(key_display(p) for p in key.partition))
    if key.order:
        items = [f"{key_display(o)}{' DESC' if d else ''} NULLS {'FIRST' if n else 'LAST'}"
                 for o, d, n in zip(key.order, key.descending, key.nulls_first, strict=True)]
        spec.append("ORDER BY " + ", ".join(items))
    if key.frame is not None:
        spec.append(_frame_display(key.frame))
    return f"{head} OVER ({' '.join(spec)})"


def _arithmetic_display(key: ArithmeticKey) -> str:
    rendered = [
        f"({key_display(o)})" if isinstance(o, ArithmeticKey) else key_display(o)
        for o in key.operands
    ]
    if len(rendered) == 1:
        return f"not {rendered[0]}" if key.op == "not" else f"{key.op}{rendered[0]}"
    return f" {key.op} ".join(rendered)


def _time_point_cmp_display(key: TimePointCmpKey) -> str:
    if key.literal_on_left:
        return f"{_scalar_display(key.point)} {MIRRORED_TIME_POINT_OP[key.op]} {key_display(key.operand)}"
    return f"{key_display(key.operand)} {key.op} {_scalar_display(key.point)}"


def _fragment_display(key: SqlFragmentKey) -> str:
    text = key.template
    for i, ref in enumerate(key.refs):
        text = text.replace(f"{{r{i}}}", key_display(ref))
    return text


def field_display(path: KeyPath, leaf: str) -> str:
    """A field reference as written: its path then its leaf."""
    return ".".join((*map(display_token, path), leaf))


def shown_field(key: FieldKey | FieldSqlKey) -> str:
    """A field's name in a message: ``alias.field`` where its query wrote a joined relation's field, else its leaf."""
    return key_display(key) if isinstance(key, FieldKey) and key.written is not None else field_leaf(key)


def _leaf_display(key: ValueKey) -> str | None:
    if isinstance(key, FieldKey):
        if key.written is not None and not key.path:
            alias, field = key.written
            return field_display((alias,) if alias is not None else (), field)
        return field_display(key.path, key.leaf)
    if isinstance(key, FieldSqlKey):
        return field_display(key.path, key.field_name)
    if isinstance(key, StarKey):
        return ".".join((*map(display_token, key.path), "*"))
    if isinstance(key, LiteralKey):
        return _scalar_display(key.value)
    if isinstance(key, AttachedKey):
        return f"{REGROUP_LEAF_PREFIX}{key.attach}"
    return None


def _listed_display(key: ValueKey) -> str | None:
    """Display of a key reading or holding several values, else ``None``."""
    if isinstance(key, InKey):
        values = ", ".join(key_display(v) for v in key.values)
        return f"{key_display(key.field)} {'not in' if key.negated else 'in'} ({values})"
    if isinstance(key, ArrayLiteralKey):
        return f"[{', '.join(key_display(v) for v in key.values)}]"
    if isinstance(key, ListSetKey):
        return key_display(key.source)
    return None


def bucket_remedy(key: ValueKey) -> str | None:
    """``date_trunc('<part>', <operand>)`` for a ``date_part`` extraction whose part is a granularity, else ``None``."""
    if isinstance(key, ScalarCallKey) and key.name == "date_part" and len(key.args) == 2:
        part, operand = key.args
        if isinstance(part, LiteralKey) and part.value in GRANULARITY_NAMES and isinstance(operand, VALUE_KEY_TYPES):
            return f"date_trunc('{part.value}', {key_display(cast(ValueKey, operand))})"
    return None


def first_bucket_remedy(keys: Any) -> str | None:
    """``bucket_remedy`` of the first extraction among ``keys``."""
    return next((r for k in keys if (r := bucket_remedy(k)) is not None), None)


def key_display(key: ValueKey) -> str:
    """User-facing expression text of any key kind."""
    shown = _leaf_display(key) or _listed_display(key) or _structural_display(key) or _call_like_display(key)
    if shown is not None:
        return shown
    raise TypeError(f"key_display has no rule for {type(key).__name__}")


def _structural_display(key: ValueKey) -> str | None:
    if isinstance(key, TimeTruncKey):
        return f"date_trunc('{key.granularity}', {key_display(key.source)})"
    if isinstance(key, AggregateKey):
        return _aggregate_display(key)
    if isinstance(key, TransformKey):
        return _transform_display(key)
    if isinstance(key, WindowKey):
        return window_display(key)
    if isinstance(key, ArithmeticKey):
        return _arithmetic_display(key)
    return None


def _call_like_display(key: ValueKey) -> str | None:
    if isinstance(key, ScalarCallKey):
        return _call_display(key.name, [_arg_display(a) for a in key.args])
    if isinstance(key, CastKey):
        return f"{'TRY_CAST' if key.try_ else 'CAST'}({key_display(key.source)} AS {key.type_text})"
    if isinstance(key, TimePointCmpKey):
        return _time_point_cmp_display(key)
    if isinstance(key, SqlFragmentKey):
        return _fragment_display(key)
    if isinstance(key, RelativeGrainKey):
        return _call_display(key.op, [key_display(k) for k in key.keys])
    if isinstance(key, FillMemberKey):
        own = key.values == key.member or (isinstance(key.member, TimeTruncKey) and key.values == key.member.source)
        return _call_display("fill", [key_display(key.member), *([] if own else [key_display(key.values)])])
    if isinstance(key, AsOfKey):
        return _call_display(AS_OF, [] if key.index == 1 else [str(key.index)])
    return None


def _decimal_to_plain_str(value: Decimal) -> str:
    """``value`` as a plain-decimal string, no scientific notation: ``str(Decimal("1E-7"))`` yields ``"1E-7"``, which the generator's ``_SAFE_AGG_PARAM_RE`` allowlist rejects."""
    s = f"{value:f}"
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def agg_kwarg_canonical_str(value: Any) -> str:
    """An ``AggregateKey`` scalar or field parameter as the SQL-string form the generator's ``_validate_agg_param_value``
    accepts; ``bool`` / ``None`` and any other kind raise."""
    if isinstance(value, bool):
        # bool is-a int, must check first.
        raise TypeError(
            f"AggregateKey kwarg cannot be bool: {value!r}",
        )
    if value is None:
        raise TypeError("AggregateKey kwarg cannot be None")
    if isinstance(value, Decimal):
        return _decimal_to_plain_str(value)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        # Decimal(str(float)) preserves human-readable text (matches planner normalize_scalar).
        return _decimal_to_plain_str(Decimal(str(value)))
    if isinstance(value, str):
        return value
    if isinstance(value, CustomGranularity):
        return value.name
    if isinstance(value, (FieldKey, FieldSqlKey)):
        return ".".join((*map(display_token, value.path), value.leaf if isinstance(value, FieldKey) else value.field_name))
    raise TypeError(
        f"AggregateKey kwarg value of type {type(value).__name__!r} "
        f"is not supported: {value!r}",
    )


def functional_agg_text(*, source: str, suffix: str) -> str:
    """Functional text of ``(source, suffix)``: ``("price", "percentile(p=0.9)")`` → ``percentile(price, p=0.9)``."""
    name, paren, rest = suffix.strip().partition("(")
    args = rest.rstrip()[:-1].strip() if paren else ""
    inner = f"{source}, {args}" if args else source
    return f"{name.strip()}({inner})"

