"""The Mode-B grammar.

``parse_expr(text) -> ParsedExpr`` parses a Mode-B expression (``DatasetMetric.expression``,
query metrics / dimensions / filters / order) with one SQL-compatible pyparsing grammar —
pure syntax, no scope resolution or named-metric expansion (binder's job). Every spelling
of a construct collapses to one node: CASE → ``iif``, ``EXTRACT`` → ``date_part``,
``count(distinct x)`` → ``count_distinct``, ``BETWEEN`` → its conjunction, ``x::t`` →
``Cast``, interval literals → ``date_add``, regex operators → ``regexp_like``, JSON arrows and
aliases → ``json_value``, ``date_trunc(unit, x)`` → ``unit(x)``.
"""

from __future__ import annotations

import contextlib
import datetime
import math
import re
import threading
import unicodedata
from collections.abc import Generator
from decimal import Decimal, InvalidOperation
from enum import Enum
from functools import lru_cache, partial
from itertools import count
from types import MappingProxyType
from typing import AbstractSet, Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Set, Tuple, TypeGuard, Union, cast

import pyparsing as pp
from pydantic import BaseModel, ConfigDict

from slayer.core.direction import (
    SORT_ITEMS,
    bare_sort_item,
    empty_order_by,
    normalize_direction,
    order_by_conflict,
    rank_direction,
    sort_item_outside_order_by,
)
from slayer.core.enums import (
    ALL_TRANSFORMS,
    AMBIGUOUS_WEEKDAY_NAMES,
    BUILTIN_AGGREGATIONS,
    DATE_PART_ALIASES,
    GRANULARITY_NAMES,
    PART_ONLY_WORDS,
    AGG_FUNCTION,
    RANK_FAMILY_TRANSFORMS,
    SHADOWABLE_PART_CALLS,
    RESERVED_NAMES,
    WEEKDAY_CALLS,
    TimeGranularity,
    normalize_aggregation_name,
    part_call_hint,
)
from slayer.core.errors import (
    AggArgumentError,
    ArrayAggOrderError,
    CallArgumentError,
    ColonSpellingError,
    GranularityCallError,
    ReservedFunctionNameError,
    SlayerError,
    SlayerSqlParameterError,
    SlayerSqlSyntaxError,
    TransformArgumentError,
    UnknownFunctionError,
    VariableError,
)
from slayer.core.json_path import JsonPathError, check_key, json_path_text, parse_json_path
from slayer.core.legacy_spellings import LegacySpan, note_legacy_spellings
from slayer.core.keys import (
    AS_OF, DATE_UNIT_ARGS, RESERVED_SCALAR_NAMES, SCALAR_FUNCTIONS, SCALAR_SPELLING_REGISTRY, SPELLING_REWRITE, check_scalar_arity,
)
from slayer.core.names import did_you_mean, match_name, quoted_segment, spelled_name
from slayer.core.regex_pattern import RegexPattern
from slayer.core.scalar_args import STRING_SLOTS, check_path, check_pattern, check_replacement, slot_name


# ---------------------------------------------------------------------------
# ParsedExpr family
# ---------------------------------------------------------------------------


class _BaseNode(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)


class Ref(_BaseNode):
    name: str
    # Written double-quoted; not part of identity.
    quoted: bool = False
    # Written as ``AGG(…)``: must name a dataset metric; not part of identity.
    evaluated: bool = False

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Ref) and self.name == other.name

    def __hash__(self) -> int:
        return hash(("Ref", self.name))


class DottedRef(_BaseNode):
    parts: Tuple[str, ...]
    # Some segment was written double-quoted; not part of identity.
    quoted: bool = False
    # Per segment, whether it was double-quoted (empty: none); not part of identity.
    quoted_parts: Tuple[bool, ...] = ()
    # Written as ``AGG(…)``: must name a dataset metric; not part of identity.
    evaluated: bool = False

    def quoted_at(self, i: int) -> bool:
        return 0 <= i < len(self.quoted_parts) and self.quoted_parts[i]

    def __eq__(self, other: object) -> bool:
        return isinstance(other, DottedRef) and self.parts == other.parts

    def __hash__(self) -> int:
        return hash(("DottedRef", self.parts))


class StarSource(_BaseNode):
    pass


class Literal(_BaseNode):
    value: Decimal | str | bool | None = None


class TemporalLiteral(_BaseNode):
    """``DATE '…'`` / ``TIMESTAMP '…'`` / ``TIME '…'``; the text is validated at binding."""

    kind: str
    text: str


class Placeholder(_BaseNode):
    """An unsubstituted ``{name}`` variable in a literal slot."""

    name: str
    # Offset in the parsed text; not part of identity.
    start: int = -1

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Placeholder) and self.name == other.name

    def __hash__(self) -> int:
        return hash(("Placeholder", self.name))


class Positional(_BaseNode):
    """A statement's positional placeholder ``$N`` / ``?``, standing where a literal does until a value is bound."""

    number: int


class TupleLit(_BaseNode):
    """Literal-only list RHS for ``IN`` / ``NOT IN``; in a statement a placeholder may stand for one item."""

    elements: Tuple[Literal | TemporalLiteral | Placeholder, ...]


class ArrayLit(_BaseNode):
    """A bracketed literal list ``['a', 'b']`` (``[]`` empty)."""

    elements: Tuple[Any, ...] = ()


class BoundVariable(_BaseNode):
    """Variable ``name`` filling a whole ``IN`` right-hand side: its ``values``, one list (``listed``) or one value;
    the left side's type decides which it is."""

    name: str
    values: Tuple[Any, ...]
    listed: bool


class AggCall(_BaseNode):
    source: Any
    agg: str
    args: Tuple[Any, ...] = ()
    kwargs: Tuple[Tuple[str, Any], ...] = ()
    # ``FILTER (WHERE …)`` predicate.
    filter: Any = None
    # A library-named call ill-formed as the library function: its error, raised unless the owner defines ``agg``.
    library_error: Optional[str] = None
    # ``ARRAY_AGG``'s leading ``DISTINCT`` and in-call ``ORDER BY``.
    distinct: bool = False
    order: Tuple["OrderItem", ...] = ()
    #: A statement's ``PER (…)`` ending the argument.
    per: Tuple["PerKey", ...] = ()


class PerKey(_BaseNode):
    """A statement's ``PER`` key: ``key [WITH FILL [FROM (query) | FROM field]]``; ``values`` is what ``FROM`` reads."""

    key: Any
    fill: bool = False
    values: Any = None


class TransformCall(_BaseNode):
    op: str
    input: Any
    args: Tuple[Any, ...] = ()
    kwargs: Tuple[Tuple[str, Any], ...] = ()


class ScalarCall(_BaseNode):
    name: str
    args: Tuple[Any, ...] = ()
    # The callee and arguments as written (a function or spelling an owning dataset's aggregation may shadow; a
    # spelling rewrites its arguments); not part of identity.
    written: Optional[str] = None
    written_args: Optional[Tuple[Any, ...]] = None
    # A ``contains`` written ``x IN y`` / ``x = ANY(y)`` (that spelling): list-only, written back as ``x in y``; not
    # part of identity.
    list_membership: Optional[str] = None

    def __eq__(self, other: object) -> bool:
        return isinstance(other, ScalarCall) and (self.name, self.args) == (other.name, other.args)

    def __hash__(self) -> int:
        return hash(("ScalarCall", self.name, self.args))


class DateTrunc(_BaseNode):
    """``date_trunc('<unit>', value)``, the time bucket; the lower-cased unit is resolved at binding."""

    unit: str
    value: Any


class NamedArg(_BaseNode):
    """An unparenthesised ``name = value`` argument of a non-scalar call: a keyword argument when ``name`` is a
    parameter of the callee, else the comparison (classified at binding)."""

    name: str
    value: Any


class Cast(_BaseNode):
    """``CAST(x AS t)`` / ``x::t`` / ``TRY_CAST(x AS t)``; ``type_text`` is the normalised author type."""

    source: Any
    type_text: str
    try_: bool = False
    # A spelling's callee and arguments as written (``TO_DATE(s)``), as on ``ScalarCall``; not part of identity.
    written: Optional[str] = None
    written_args: Optional[Tuple[Any, ...]] = None

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Cast) and (self.source, self.type_text, self.try_) == (
            other.source, other.type_text, other.try_)

    def __hash__(self) -> int:
        return hash(("Cast", self.source, self.type_text, self.try_))


class Arith(_BaseNode):
    op: str
    left: Any
    right: Any


class UnaryOp(_BaseNode):
    op: str
    operand: Any


class Cmp(_BaseNode):
    op: str
    left: Any
    right: Any
    # Written as a single `=`; not part of identity.
    single_eq: bool = False

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Cmp) and (self.op, self.left, self.right) == (other.op, other.left, other.right)

    def __hash__(self) -> int:
        return hash(("Cmp", self.op, self.left, self.right))


class BoolOp(_BaseNode):
    op: str
    operands: Tuple[Any, ...]


class OrderItem(_BaseNode):
    """One ``ORDER BY`` item of a window or an ``ARRAY_AGG``: ``value [ASC|DESC] [NULLS FIRST|LAST]``."""

    value: Any
    descending: bool = False
    #: ``"first"`` / ``"last"``, resolved at parse when omitted (Ossie: NULL is the largest value).
    nulls: str = "last"


class WindowFrame(_BaseNode):
    """A ``ROWS`` / ``RANGE`` frame; each bound is ``(kind, offset)``, ``end`` ``None`` for a single start bound."""

    unit: str
    start: Tuple[str, Optional[Decimal]]
    end: Optional[Tuple[str, Optional[Decimal]]] = None


class AggOf(_BaseNode):
    """A statement's ``AGG`` call the native language refuses: over anything but one reference."""

    argument: Any


class Filtered(_BaseNode):
    """``operand FILTER (WHERE condition)`` on a term other than an aggregation call."""

    operand: Any
    condition: Any


class WindowCall(_BaseNode):
    """``function OVER (PARTITION BY … ORDER BY … frame)``."""

    function: Any
    partition: Tuple[Any, ...] = ()
    order: Tuple[OrderItem, ...] = ()
    frame: Optional[WindowFrame] = None
    #: A statement's ``PARTITION BY EXCLUDING``: ``partition`` lists the keys left out.
    excluding: bool = False


class RelativeGrain(_BaseNode):
    """A relative partition value ``plus(k, …)`` / ``except(k, …)``: the context grain with ``keys`` added or removed."""

    op: str
    keys: Tuple[Any, ...] = ()


class FillKey(_BaseNode):
    """A filled member ``fill(k[, V])``: ``key`` filled from the distinct values of ``values``, ``None`` for its own."""

    key: Any
    values: Any = None


class AsOf(_BaseNode):
    """``as_of()`` or ``as_of(n)``: the n-th value, counting from 1, of the instant an earlier interval hop binds;
    read only in a relationship's condition."""

    #: The index as written; ``None`` for ``as_of()``, which reads the first value.
    index: Optional[int] = None

    @property
    def position(self) -> int:
        """Which value of the instant this reads, counting from 1."""
        return self.index or 1


#: The relative partition spellings.
RELATIVE_OPS = frozenset({"plus", "except"})
FILL_CALL = "fill"


ParsedExpr = Union[
    Ref, DottedRef, StarSource, Literal, TemporalLiteral, Placeholder, Positional, TupleLit, ArrayLit, BoundVariable,
    AggCall, TransformCall, ScalarCall, DateTrunc, NamedArg, Cast,
    Arith, UnaryOp, Cmp, BoolOp, WindowCall, AggOf, Filtered, RelativeGrain, FillKey, AsOf,
]

#: Ossie's ranking and offset window functions with their argument counts; under ``OVER`` they stay undispatched.
WINDOW_FUNCTION_ARITIES: Mapping[str, Tuple[int, int]] = MappingProxyType({
    "row_number": (0, 0), "rank": (0, 0), "dense_rank": (0, 0), "percent_rank": (0, 0), "cume_dist": (0, 0),
    "ntile": (1, 1), "lag": (1, 3), "lead": (1, 3), "first_value": (1, 1), "last_value": (1, 1),
    "nth_value": (2, 2),
})
#: The aggregations Ossie windows, by their SQL spelling under ``OVER``.
WINDOW_AGGREGATES = frozenset({
    "sum", "count", "count_distinct", "avg", "min", "max", "stddev", "stddev_pop", "stddev_samp", "variance",
    "var_pop", "var_samp", "median", "percentile",
})


def unwindowable_function(window: "WindowCall") -> Optional[str]:
    """The function ``window`` applies when Ossie does not window it, else ``None``."""
    call = window.function
    if isinstance(call, ScalarCall) and call.name in WINDOW_FUNCTION_ARITIES:
        return None
    if isinstance(call, AggCall):
        agg = call.agg.lower()
        if agg in WINDOW_AGGREGATES and not call.kwargs and (agg == "percentile" or not call.args):
            return None
        return call.agg
    return getattr(call, "name", type(call).__name__)


def unwindowable_reason(function: str) -> str:
    """Why a window cannot apply ``function`` (an :func:`unwindowable_function` result)."""
    return (f"`{function}` cannot run under OVER: a window applies a ranking or offset function (ROW_NUMBER, RANK, "
            f"LAG, …) or an Ossie aggregation (SUM, COUNT, AVG, MIN, MAX, …)")


# ---------------------------------------------------------------------------
# Lexical helpers
# ---------------------------------------------------------------------------


# Masked ``{name}`` placeholders: the braces become private-use sentinels, so offsets hold.
_PH_OPEN, _PH_CLOSE = "", ""
_VAR_NAME = r"(?a:[A-Za-z_]\w*)"
_CODE_PLACEHOLDER_RE = re.compile(r"\{\{|\}\}|\{(" + _VAR_NAME + r")\}")
_LITERAL_VALUES = "variables supply literal values"
def _optional_blocks() -> str:
    return (f"Optional blocks '{{? ... ?}}' are supported only on raw-SQL dataset surfaces, not in "
            f"{_reader('Mode-B')} expressions.")



_DISTINCT_ONLY = ("DISTINCT is supported only over one value other than *, as count(distinct x), sum(distinct x), "
                  "avg(distinct x), min(distinct x) and max(distinct x), i.e. count_distinct(x), sum_distinct(x), "
                  "avg_distinct(x), min(x) and max(x), and as array_agg(distinct x)")
#: Calls taking a leading DISTINCT, and the aggregation each spells.
_DISTINCT_CALLS = {"count": "count_distinct", "sum": "sum_distinct", "avg": "avg_distinct", "min": "min", "max": "max"}
#: SQL's list aggregate: it keeps its DISTINCT and takes an in-call ORDER BY.
ARRAY_AGG = "array_agg"
_CALL_ORDER_ONLY = "ORDER BY inside a call's parentheses is supported only in ARRAY_AGG(x ORDER BY …)"
#: The DISTINCT calls Ossie Layer 1 defines.
_OSSIE_DISTINCT_CALLS = frozenset({"count", "sum"})
#: Ordered-set aggregates (``F(p) WITHIN GROUP (ORDER BY x)``), and the aggregation each spells.
_ORDERED_SET_CALLS = {"percentile_cont": "percentile", "percentile_disc": "percentile_disc"}
_ORDERED_SET_ONLY = ("WITHIN GROUP is supported only as PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x) and "
                     "PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY x), one fraction p, ascending order")
_NOT_IN = "not in"
_IN_OPS = frozenset({"in", _NOT_IN})
_IS_NOT = "is not"


class _Problem(ValueError):
    """A grammar-level rejection; ``parse_expr`` prefixes the expression text."""

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class _Region(BaseModel):
    kind: str  # "code" | "string" | "ident" | "comment"
    start: int
    end: int


def _quoted_end(text: str, i: int) -> int:
    """End offset of the quoted span opening at ``i`` (a doubled quote escapes; unterminated runs to the end)."""
    quote, j, n = text[i], i + 1, len(text)
    while j < n:
        if text[j] != quote:
            j += 1
        elif j + 1 < n and text[j + 1] == quote:
            j += 2
        else:
            return j + 1
    return n


def _block_comment_end(text: str, i: int) -> int:
    """End offset of the nesting ``/* … */`` comment opening at ``i``."""
    depth, j, n = 0, i, len(text)
    while j < n:
        pair = text[j:j + 2]
        if pair == "/*":
            depth, j = depth + 1, j + 2
        elif pair == "*/":
            depth, j = depth - 1, j + 2
            if not depth:
                return j
        else:
            j += 1
    raise _Problem(f"unterminated /* comment starting at column {i + 1}.")


def _span_end(text: str, i: int) -> Optional[Tuple[str, int]]:
    """The kind and end of a quoted span or comment opening at ``i``, else None."""
    ch, pair = text[i], text[i:i + 2]
    if ch in ("'", '"'):
        return ("string" if ch == "'" else "ident"), _quoted_end(text, i)
    if pair == "--":
        end = text.find("\n", i)
        return "comment", len(text) if end < 0 else end
    if pair == "/*":
        return "comment", _block_comment_end(text, i)
    return None


def _regions(text: str) -> List[_Region]:
    """Split ``text`` into code, ``'…'`` string, ``"…"`` identifier and SQL comment spans."""
    out: List[_Region] = []
    i = start = 0
    n = len(text)
    while i < n:
        span = _span_end(text, i)
        if span is None:
            i += 1
            continue
        if i > start:
            out.append(_Region(kind="code", start=start, end=i))
        kind, end = span
        out.append(_Region(kind=kind, start=i, end=end))
        i = start = end
    if start < n:
        out.append(_Region(kind="code", start=start, end=n))
    return out


_NON_NEWLINE = re.compile(r"[^\n]")


def _blank(chunk: str) -> str:
    return _NON_NEWLINE.sub(" ", chunk)


def _blanked(text: str, regions: List[_Region]) -> str:
    return "".join(_blank(text[r.start:r.end]) if r.kind == "comment" else text[r.start:r.end] for r in regions)


def comments_blanked(text: str) -> str:
    """``text`` with each SQL comment as spaces (newlines kept), every offset unchanged; ``text`` itself when a
    comment does not end."""
    try:
        regions = _regions(text)
    except _Problem:
        return text
    return _blanked(text, regions)


def code_replaced(text: str, *, old: str, new: str) -> str:
    """``text`` with each ``old`` that starts in code, never in a literal, quoted name or comment, as ``new``."""
    try:
        regions = _regions(text)
    except _Problem:
        return text
    out, i = [], 0
    while (j := text.find(old, i)) >= 0:
        if any(r.kind == "code" and r.start <= j < r.end for r in regions):
            out.append(text[i:j] + new)
            i = j + len(old)
        else:
            out.append(text[i:j + 1])
            i = j + 1
    return "".join(out) + text[i:]


class StringLiteralSpan(BaseModel):
    """A ``'…'`` literal at ``text[start:end]`` (quotes included) and its ``value``."""

    model_config = ConfigDict(frozen=True)

    start: int
    end: int
    value: str


def string_literal_spans(text: str) -> List[StringLiteralSpan]:
    """Each string literal of ``text`` in order, between code regions; none when ``text`` has an unterminated comment."""
    try:
        regions = _regions(text)
    except _Problem:
        return []
    return [
        StringLiteralSpan(start=r.start, end=r.end, value=text[r.start + 1:r.end - 1].replace("''", "'"))
        for r in regions if r.kind == "string" and r.end - r.start >= 2 and text[r.end - 1] == "'"
    ]


def _mask_code(chunk: str) -> str:
    if "{?" in chunk or "?}" in chunk:
        raise _Problem(_optional_blocks())
    chunk = _CODE_PLACEHOLDER_RE.sub(
        lambda m: f"{_PH_OPEN}{m.group(1)}{_PH_CLOSE}" if m.group(1) else m.group(0), chunk,
    )
    if "{" in chunk or "}" in chunk:
        raise _Problem("a brace expression is not a variable placeholder; write a variable as {name}.")
    return chunk


def _mask_placeholders(text: str) -> str:
    """``{name}`` outside string literals → sentinel-bracketed name of the same length; comments → spaces."""
    if _PH_OPEN in text or _PH_CLOSE in text:
        raise _Problem("unsupported character in expression.")
    parts: List[str] = []
    for region in _regions(text):
        chunk = text[region.start:region.end]
        if region.kind == "comment":
            chunk = _blank(chunk)
        elif region.kind == "code":
            chunk = _mask_code(chunk)
        elif region.kind == "ident" and re.search(r"\{" + _VAR_NAME + r"\}", chunk):
            raise _Problem(f"{_LITERAL_VALUES}, never an identifier.")
        parts.append(chunk)
    return "".join(parts)


class CallSpan(BaseModel):
    """A single-name call ``callee(…)`` at ``text[start:end]``: its callee as written, its name, whether that is
    double-quoted, the offset of its argument list's ``(`` and its argument count."""

    model_config = ConfigDict(frozen=True)

    callee: str
    name: str
    quoted: bool
    start: int
    paren: int
    end: int
    arguments: int


def _argument_paren(text: str, i: int) -> int:
    """The offset of the first ``(`` at or after ``i`` outside comments."""
    while text[i] != "(":
        span = _span_end(text, i)
        i = span[1] if span is not None and span[0] == "comment" else i + 1
    return i


class _State:
    """Per-parse scratch: the expression text, the farthest failure offset, the calls and method calls read, the
    non-Ossie spellings rewritten and, while rewriting, the colon spans."""

    def __init__(self) -> None:
        self.text = ""
        self.farthest = 0
        self.calls: Dict[Tuple[int, int], CallSpan] = {}
        self.methods: Dict[Tuple[int, int], LegacySpan] = {}
        self.spellings: Dict[str, None] = {}
        self.spans: Optional[List["_ColonSpan"]] = None
        #: While ``reference_spans`` reads: each reference node by id, with its offsets.
        self.refs: Optional[Dict[int, Tuple[Any, int, int]]] = None
        #: While ``literal_comparisons`` reads: each string literal by id with its offsets, and each written comparison.
        self.literals: Optional[Dict[int, Tuple[Any, int, int]]] = None
        self.compared: Optional[Dict[int, Any]] = None
        #: While ``filtered_spans`` reads: each ``Filtered`` node by id, with its offsets.
        self.filtered: Optional[Dict[int, Tuple[Any, "FilteredSpan"]]] = None
        #: While ``respell_portable`` reads: arithmetic operand offsets and the constructs it respells.
        self.portable: Optional["_PortableSpans"] = None
        #: While a statement's expression reads: an ill-formed ``AGG`` call becomes ``AggOf`` for the analysis to refuse.
        self.statement = False
        #: While a statement's expression reads or is judged: the spellings only a statement reads are read.
        self.statement_spellings = False
        #: While a statement's text is read: an unreadable text is reported in a statement's terms.
        self.worded = False

    def reset(self, text: str) -> None:
        self.text, self.farthest, self.calls, self.methods, self.spellings = text, 0, {}, {}, {}


_STATE = _State()
# Re-entrant: rendering inside a parse action probes the grammar (``_probe_tree``).
_PARSE_LOCK = threading.RLock()


def _reader(native: str) -> str:
    """The language being read, as its errors name it: ``native`` unless a statement is read."""
    return "SLayer SQL" if _statement_read() else native


def _statement_read() -> bool:
    """Whether this thread reads a statement; another thread's read is waited out."""
    with _PARSE_LOCK:
        return _STATE.worded or _STATE.statement_spellings


def _unread(text: str) -> str:
    """How an expression ``text`` that does not read is named, in the language being read."""
    if _statement_read():
        return f"cannot read the expression {text!r}"
    return f"Invalid Mode-B expression {text!r}"


@contextlib.contextmanager
def _statement_wording() -> Generator[None]:
    """Within the block, an unreadable text is reported in a statement's terms."""
    with _PARSE_LOCK:
        outer, _STATE.worded = _STATE.worded, True
        try:
            yield
        finally:
            _STATE.worded = outer


def _spelled(kind: str) -> None:
    """Note a non-Ossie spelling the parser rewrites (``nonossie_spellings``)."""
    _STATE.spellings.setdefault(kind, None)


def _spelled_call(kind: str, node: Any) -> Any:
    _spelled(kind)
    return node


class _Marker:
    """A keyword read where its presence alone matters (``EXCLUDING``)."""


def _in_statement() -> bool:
    return _STATE.statement


def _record_failure(_s: str, loc: int, _expr: Any, _err: Any) -> None:
    if loc > _STATE.farthest:
        _STATE.farthest = loc


def _on(element: pp.ParserElement, fn: Callable[[List[Any]], Any]) -> pp.ParserElement:
    """``element`` producing ``fn(tokens)``, groups as plain lists."""
    def action(toks: pp.ParseResults) -> Any:
        return fn(toks.as_list())
    return element.set_parse_action(action)


def _first(toks: pp.ParseResults) -> str:
    """The first token of a terminal match, as text."""
    return str(toks[0])


def _t(element: pp.ParserElement) -> pp.ParserElement:
    """A terminal whose failures feed the farthest-failure error position."""
    element.set_fail_action(_record_failure)
    return element


def _fail(detail: str) -> pp.ParserElement:
    """Matches nothing and raises ``detail`` — the committed branch of a construct."""
    def _raise(_s: str, _loc: int, _toks: pp.ParseResults) -> None:
        raise _Problem(detail)
    return pp.Empty().set_parse_action(_raise)


def _need(element: pp.ParserElement, detail: str) -> pp.ParserElement:
    return element | _fail(detail)


_RUN_CHAR = r"[^\x00-\x08\x0e-\x1f\x7f!-/:-@\[-^`{-~\s]"
_RUN = r"(?!\d)" + _RUN_CHAR + r"+"


class _Word:
    """A lexed identifier: the raw spelling, its NFKC name, and whether it was double-quoted."""

    __slots__ = ("raw", "name", "quoted")

    def __init__(self, raw: str, name: str, quoted: bool) -> None:
        self.raw = raw
        self.name = name
        self.quoted = quoted


def _bare_word(s: str, loc: int, toks: pp.ParseResults) -> _Word:
    raw = _first(toks)
    name = unicodedata.normalize("NFKC", raw)
    if not name.isidentifier():
        raise pp.ParseException(s, loc, f"{raw!r} is not an identifier")
    return _Word(raw=raw, name=name, quoted=False)


def _quoted_word(toks: List[Any]) -> _Word:
    raw = toks[0]
    name = raw[1:-1].replace('""', '"')
    if not name:
        raise _Problem('an empty quoted identifier "" names nothing.')
    return _Word(raw=raw, name=name, quoted=True)


def _kw(*words: str) -> pp.ParserElement:
    """An ASCII-exact, case-insensitive keyword (a Unicode case-fold spoof is never one)."""
    wanted = frozenset(words)
    def is_keyword(toks: pp.ParseResults) -> bool:
        raw = _first(toks)
        return raw.isascii() and raw.lower() in wanted
    return _t(pp.Regex(_RUN).add_condition(is_keyword).set_name("/".join(w.upper() for w in words)))


def _sym(pattern: str, name: str) -> pp.ParserElement:
    return _t(pp.Regex(pattern).set_name(name))


LPAR, RPAR = pp.Suppress(_sym(r"\(", "'('")), pp.Suppress(_sym(r"\)", "')'"))
LBRACK, RBRACK = pp.Suppress(_sym(r"\[", "'['")), pp.Suppress(_sym(r"\]", "']'"))
COMMA = pp.Suppress(_sym(",", "','"))
DOT = pp.Suppress(_sym(r"\.", "'.'"))
STAR = _sym(r"\*(?!\*)", "'*'")
COLON = pp.Suppress(_sym(r":(?!:)", "':'"))
DCOLON = pp.Suppress(_sym("::", "'::'"))
EQ = pp.Suppress(_sym(r"=(?!=)", "'='"))

_BARE = _t(pp.Regex(_RUN).set_name("identifier")).set_parse_action(_bare_word)
_QUOTED = _on(_t(pp.Regex(r'"(?:[^"]|"")*"').set_name("quoted identifier")), _quoted_word)
_PLACEHOLDER = _t(pp.Regex(_PH_OPEN + "(" + _VAR_NAME + ")" + _PH_CLOSE).set_name("variable"))


def _number(toks: List[Any]) -> Literal:
    text = toks[0]
    return Literal(value=Decimal(text))


def _string(_s: str, loc: int, toks: pp.ParseResults) -> Literal:
    raw = _first(toks)
    node = Literal(value=raw[1:-1].replace("''", "'"))
    if _STATE.literals is not None:
        _STATE.literals[id(node)] = (node, loc, loc + len(raw))
    return node


def _written_comparison(node: Any) -> Any:
    """``node``, recorded for ``literal_comparisons`` as a comparison written in the text."""
    if _STATE.compared is not None:
        _STATE.compared[id(node)] = node
    return node


_NUMBER = _on(_t(pp.Regex(r"(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?").set_name("number")), _number)
_STRING = _t(pp.Regex(r"'(?:[^']|'')*'").set_name("string")).set_parse_action(_string)
_CONSTANT_WORDS = {"True": True, "False": False, "None": None}
_SQL_CONSTANT_WORDS = {"true": True, "false": False, "null": None}


def _constant_value(raw: str) -> Tuple[bool, Any]:
    if raw in _CONSTANT_WORDS:
        return True, _CONSTANT_WORDS[raw]
    if raw.isascii() and raw.lower() in _SQL_CONSTANT_WORDS:
        return True, _SQL_CONSTANT_WORDS[raw.lower()]
    return False, None


def _constant(s: str, loc: int, toks: pp.ParseResults) -> Literal:
    known, value = _constant_value(_first(toks))
    if not known:
        raise pp.ParseException(s, loc, "not a constant")
    return Literal(value=value)


_CONSTANT = _t(pp.Regex(_RUN).set_name("constant")).set_parse_action(_constant)


def _placeholder_node(s: str, loc: int, toks: pp.ParseResults) -> Placeholder:
    raw = _first(toks)
    end = loc + len(raw)
    rest = s[end:].lstrip()
    if rest.startswith(("(", ".")) or (rest.startswith(":") and not rest.startswith("::")):
        raise _Problem(f"{_LITERAL_VALUES}; a variable cannot name a function, field or path.")
    return Placeholder(name=raw[1:-1], start=loc)


def _reject_placeholder(_s: str, _loc: int, _toks: pp.ParseResults) -> None:
    raise _Problem(f"{_LITERAL_VALUES}; a variable cannot name a field or path segment.")


def _reject_placeholder_kwarg(_s: str, _loc: int, _toks: pp.ParseResults) -> None:
    raise _Problem(f"{_LITERAL_VALUES}; a variable cannot name a keyword argument.")


# ---------------------------------------------------------------------------
# Grammar
# ---------------------------------------------------------------------------


expr = pp.Forward()
expr.set_name("expression")
_concat_level = pp.Forward()

_SEGMENT = _BARE | _QUOTED
_PATH = pp.Group(_SEGMENT + pp.ZeroOrMore(DOT + (_SEGMENT | _PLACEHOLDER.copy().set_parse_action(_reject_placeholder))))


def _path_node(words: List[_Word]) -> Ref | DottedRef:
    quoted = any(w.quoted for w in words)
    if len(words) == 1:
        return Ref(name=words[0].name, quoted=quoted)
    return DottedRef(parts=tuple(w.name for w in words), quoted=quoted, quoted_parts=tuple(w.quoted for w in words))


def _star_path_node(words: List[_Word]) -> DottedRef:
    return DottedRef(parts=(*(w.name for w in words), "*"), quoted=any(w.quoted for w in words),
                     quoted_parts=(*(w.quoted for w in words), False))


_PATH_STAR = pp.Group(_PATH + DOT + pp.Suppress(STAR))
_DATASET_STAR = _on(_PATH_STAR.copy(), lambda toks: _star_path_node(toks[0][0]))


def dataset_star_of(text: str) -> Optional[DottedRef]:
    """``text`` read as one dataset star ``<path>.*``, else ``None``."""
    try:
        found = _DATASET_STAR.parse_string(text.strip(), parse_all=True)[0]
    except pp.ParseException:
        return None
    return found if isinstance(found, DottedRef) else None


class _Distinct:
    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value = value


def _spanned(build: Callable[[Any], Any]) -> Callable[[List[Any]], Any]:
    """A ``pp.Located`` reference's action: ``build`` over its value, its offsets recorded for ``reference_spans``."""
    def action(toks: List[Any]) -> Any:
        node = build(toks[1])
        if _STATE.refs is not None:
            _STATE.refs[id(node)] = (node, toks[0], toks[2])
        return node
    return action


_ARG_END = pp.FollowedBy(_sym(r"[,)]", "',' or ')'"))
_STAR_ARG = _on((pp.Located(pp.Suppress(STAR)) + _ARG_END), _spanned(lambda _value: StarSource()))
_PATH_STAR_ARG = _on((pp.Located(_PATH_STAR) + _ARG_END), _spanned(lambda value: _star_path_node(value[0][0])))
_SEQ_ITEMS = pp.Group(pp.Optional(pp.DelimitedList(expr, allow_trailing_delim=True)))
_LIST_VALUE = _on((LBRACK + _SEQ_ITEMS + RBRACK), lambda toks: tuple(toks[0]))
_TUPLE_VALUE = _on((LPAR + pp.Group(expr + pp.OneOrMore(COMMA + expr) + pp.Optional(COMMA)) + RPAR), lambda toks: tuple(toks[0]))
_DISTINCT_VALUE = _kw("distinct") + _fail(f"{_DISTINCT_ONLY}.")
_KW_VALUE = _DISTINCT_VALUE | _LIST_VALUE | _TUPLE_VALUE | _STAR_ARG | _PATH_STAR_ARG | expr
def _named_arg(toks: List[Any]) -> NamedArg:
    """A ``name = value`` argument, the name's offsets recorded for ``reference_spans`` (a comparison reads it)."""
    node = NamedArg(name=toks[1][0].name, value=toks[3])
    if _STATE.refs is not None:
        _STATE.refs[id(node)] = (node, toks[0], toks[2])
    return node


_KWARG = _on((pp.Located(_BARE) + EQ + _KW_VALUE), _named_arg)
_PH_KWARG = (_PLACEHOLDER + EQ).set_parse_action(_reject_placeholder_kwarg)
_VALUE_ARG = _STAR_ARG | _PATH_STAR_ARG | expr
_DISTINCT_ARG = _on((pp.Suppress(_kw("distinct")) + _need(_VALUE_ARG, f"{_DISTINCT_ONLY}.")), lambda toks: _Distinct(value=toks[0]))
_UNPACKING = _sym(r"\*\*", "'**'") + _fail("dictionary unpacking (**kwargs) is not supported in calls.")
_ANY_ARG = _UNPACKING | _PH_KWARG | _KWARG | _DISTINCT_ARG | _VALUE_ARG
_POSITIONAL_ARG = _UNPACKING | _PH_KWARG | _DISTINCT_ARG | _VALUE_ARG


def _arg_list(first: pp.ParserElement, rest: pp.ParserElement) -> pp.ParserElement:
    return pp.Group(pp.Optional(first + pp.ZeroOrMore(COMMA + rest) + pp.Optional(COMMA)))


def _callee_is_scalar(toks: pp.ParseResults) -> bool:
    name = toks.as_list()[0][-1].name.lower()
    return name in SCALAR_FUNCTIONS or name in DATE_PART_ALIASES


def _order_item(toks: List[Any]) -> OrderItem:
    words = [t.lower() for t in toks[1:]]
    descending = "desc" in words
    # Omitted, NULL sorts as the largest value (Ossie): last ascending, first descending.
    nulls = next((w for w in words if w in ("first", "last")), "first" if descending else "last")
    return OrderItem(value=toks[0], descending=descending, nulls=nulls)


_ORDER_ITEM = _on(
    expr + pp.Optional(_kw("asc", "desc"))
    + pp.Optional(pp.Suppress(_kw("nulls")) + _need(_kw("first", "last"), "NULLS needs FIRST or LAST.")),
    _order_item,
)
_ORDER = _on(
    pp.Suppress(_kw("order")) + _need(pp.Suppress(_kw("by")), "ORDER needs BY.")
    + _need(pp.Group(pp.DelimitedList(_ORDER_ITEM)), "ORDER BY needs a value."),
    lambda toks: ("order", tuple(toks[0])),
)

_PER_FORM = "a PER key is <key> [WITH FILL [FROM (<query>) | FROM <field>]]."
_GROUP_FILL_FORM = "a WITH after a GROUP BY key is WITH FILL [FROM (<query>) | FROM <field>]"
_FILL = _on(pp.Suppress(_kw("with")) + _need(pp.Suppress(_kw("fill")), _PER_FORM)
            + pp.Optional(pp.Suppress(_kw("from")) + _need(expr, _PER_FORM)),
            lambda toks: ("fill", toks[0] if toks else None))
_PER_KEY = _on(expr + pp.Optional(_FILL), lambda toks: PerKey(key=toks[0], fill=len(toks) > 1,
                                                              values=toks[1][1] if len(toks) > 1 else None))
# Read only in a statement: ``<aggregate>(<expr> PER (<key>, …))``.
_PER = _on(pp.Suppress(_kw("per").add_condition(_in_statement) + pp.FollowedBy(LPAR)) + LPAR
           + _need(pp.Group(pp.DelimitedList(_PER_KEY)), "PER needs a key.") + _need(RPAR, _PER_FORM),
           lambda toks: ("per", tuple(toks[0])))
_SCALAR_CALL = _PATH.copy().add_condition(_callee_is_scalar) + LPAR + _arg_list(_POSITIONAL_ARG, _POSITIONAL_ARG) + RPAR
_OTHER_CALL = _PATH + LPAR + _arg_list(_ANY_ARG, _ANY_ARG) + pp.Optional(_ORDER) + pp.Optional(_PER) + RPAR
_CALL = _SCALAR_CALL | _OTHER_CALL


def _split_args(items: List[Any], *, call: str) -> Tuple[Tuple[Any, ...], Tuple[Tuple[str, Any], ...], bool]:
    """The arguments in written order (``name = value`` ones as ``NamedArg``), no keywords, and a leading DISTINCT."""
    positional: List[Any] = []
    distinct = False
    named: set = set()
    for i, item in enumerate(items):
        if isinstance(item, NamedArg):
            if item.name in named:
                raise _Problem(f"{call}() got keyword argument {item.name!r} more than once.")
            named.add(item.name)
        if isinstance(item, _Distinct):
            if i != 0:
                raise _Problem(f"{_DISTINCT_ONLY}.")
            distinct = True
            item = item.value
        if isinstance(item, tuple):
            raise _Problem(f"{call}(): a list is only valid as a keyword-argument value.")
        positional.append(item)
    return tuple(positional), (), distinct


class _PendingCall:
    """A parsed call at ``text[start:end]``, dispatched once its postfix is known (a trailing ``OVER (`` rejects
    first, or picks a window function's reading)."""

    __slots__ = ("words", "items", "start", "end", "order", "per")

    def __init__(self, words: List[_Word], items: List[Any], start: int, end: int,
                 order: Optional[Tuple[OrderItem, ...]] = None, per: Tuple[PerKey, ...] = ()) -> None:
        self.words = words
        self.items = items
        self.start = start
        self.end = end
        #: An in-call ``ORDER BY``, read only by ``ARRAY_AGG``.
        self.order = order
        #: A statement's ``PER (…)``, read only by an aggregate.
        self.per = per


def _resolve(node: Any) -> Any:
    return _dispatch_pending(node) if isinstance(node, _PendingCall) else node


def _record_call(call: _PendingCall) -> None:
    """Record the single-name ``call`` as written for ``call_spans``."""
    word = call.words[0]
    _STATE.calls[(call.start, call.end)] = CallSpan(
        callee=word.raw, name=word.name, quoted=word.quoted, start=call.start, end=call.end,
        paren=_argument_paren(_STATE.text, call.start + len(word.raw)), arguments=len(call.items),
    )


def _is_array_agg(words: List[_Word]) -> bool:
    return len(words) == 1 and words[0].name.lower() == ARRAY_AGG


_PER_ONLY = "PER ends the argument of an aggregate call, e.g. AVG(SUM(x) PER (k))"


def _dispatch_pending(call: _PendingCall) -> Any:
    node = _dispatched_pending(call)
    if call.per:
        if not isinstance(node, AggCall) or isinstance(node.source, StarSource):
            raise _Problem(f"{_PER_ONLY}.")
        node = node.model_copy(update={"per": call.per})
    return node


def _dispatched_pending(call: _PendingCall) -> Any:
    words = call.words
    name = words[-1].name
    args, kwargs, distinct = _split_args(call.items, call=name)
    if call.order is not None and not _is_array_agg(words):
        raise _Problem(f"{_CALL_ORDER_ONLY}.")
    if distinct:
        values = [a for a in args if not isinstance(a, NamedArg)]
        known = name.lower() in _DISTINCT_CALLS or name.lower() == ARRAY_AGG
        if not known or len(words) > 1 or len(values) != 1 or isinstance(args[0], (StarSource, NamedArg)):
            raise _Problem(f"{_DISTINCT_ONLY}.")
        if name.lower() not in _OSSIE_DISTINCT_CALLS and name.lower() != ARRAY_AGG:
            _spelled(f"{name.upper()}(DISTINCT …)")
        name = _DISTINCT_CALLS.get(name.lower(), name)
    if len(words) > 1:
        return _method_call(
            path=tuple(w.name for w in words[:-1]), name=name, args=args, kwargs=kwargs, span=(call.start, call.end),
        )
    _record_call(call)
    node = _dispatch_call(name, args=args, kwargs=kwargs, original=_STATE.text)
    if _is_array_agg(words) and (distinct or call.order):
        node = _array_agg_node(node, distinct=distinct, order=call.order or ())
    return node


def sql_array_agg(call: AggCall) -> bool:
    """Whether ``call`` is SQL's ``ARRAY_AGG`` whatever its owner defines: it writes ``DISTINCT`` or ``ORDER BY``."""
    return call.distinct or bool(call.order)


def _array_agg_node(node: Any, *, distinct: bool, order: Tuple[OrderItem, ...]) -> AggCall:
    """``node`` (an ``array_agg`` call) with its ``DISTINCT`` and in-call ``ORDER BY``."""
    if not isinstance(node, AggCall) or node.args or node.kwargs:
        raise _Problem("ARRAY_AGG takes one value: ARRAY_AGG([DISTINCT] x [ORDER BY …]).")
    if distinct and any(_differs_unrooted(item.value, node.source) for item in order):
        raise ArrayAggOrderError(expression=_STATE.text)
    return node.model_copy(update={"agg": ARRAY_AGG, "distinct": distinct, "order": order})


def _ref_path(node: Any) -> Tuple[str, ...] | None:
    if isinstance(node, Ref):
        return (node.name,)
    return tuple(node.parts) if isinstance(node, DottedRef) else None


def _differs_unrooted(key: Any, source: Any) -> bool:
    """Whether order ``key`` differs from ``source`` whatever the root: a reference one root-qualifies of the other
    is left to binding."""
    if key == source:
        return False
    a, b = _ref_path(key), _ref_path(source)
    if a is None or b is None:
        return True
    shorter, longer = sorted((a, b), key=len)
    return longer[len(longer) - len(shorter):] != shorter


def _pending_call(toks: List[Any]) -> _PendingCall:
    words, items, *rest = toks[1]
    tagged = dict(rest)
    return _PendingCall(words=list(words), items=list(items), start=toks[0], end=toks[2],
                        order=tagged.get("order"), per=tagged.get("per", ()))


_CALL_ATOM = _on(pp.Located(_CALL), _pending_call)

_COLON_SOURCE = (_on(pp.Suppress(STAR), lambda _toks: StarSource())
                 | _on(_PATH_STAR.copy(), lambda toks: _star_path_node(toks[0][0]))
                 | _on(_PATH.copy(), lambda toks: _path_node(list(toks[0]))))
# The removed colon spelling ``<source>:<name>[(<args>)]``: refused, or recorded by ``rewrite_colon_spans``.
_COLON_AGG = (pp.Located(_COLON_SOURCE) + COLON + pp.Located(_BARE)
              + pp.Optional(pp.Located(LPAR + pp.Located(_arg_list(_ANY_ARG, _ANY_ARG)) + RPAR)))


class _ColonSpan(BaseModel):
    """One colon span's offsets: the whole span, its source, its name (as written) and its argument list."""

    start: int
    end: int
    source: Tuple[int, int]
    name: str
    args: Optional[Tuple[int, int]] = None


def colon_twin(*, source: str, name: str, args: str = "", units: frozenset[str] = frozenset()) -> str:
    """The functional twin of the colon span ``<source>:<name>[(<args>)]``; ``units`` are further granularities."""
    if (name.lower() in GRANULARITY_NAMES or name.casefold() in units) and not args:
        return f"date_trunc('{name}', {source})"
    return f"{name}({source}, {args})" if args else f"{name}({source})"


def _colon_node(toks: List[Any]) -> AggCall:
    start, (source,), src_end, _name_start, (word,), end, *call = toks
    # ``call``: the parenthesised argument list's offsets and items.
    items: List[Any] = []
    args_at: Optional[Tuple[int, int]] = None
    if call:
        _open, (args_start, (items,), args_end), end = call
        args_at = (args_start, args_end)
    span = _ColonSpan(start=start, end=end, source=(start, src_end), name=word.raw, args=args_at)
    if _STATE.spans is None:
        text = _STATE.text
        raise ColonSpellingError(span=text[start:end], twin=colon_twin(
            source=text[start:src_end], name=span.name, args=text[args_at[0]:args_at[1]] if args_at else ""))
    _STATE.spans.append(span)
    args, kwargs, _distinct = _split_args(list(items), call=word.name)
    return AggCall(source=source, agg=word.name, args=args, kwargs=kwargs)


_on(_COLON_AGG, _colon_node)
_REF = _on(pp.Located(_PATH.copy()), _spanned(lambda value: _path_node(list(value[0]))))

# -- CASE ----------------------------------------------------------------------

_CASE_WORDS = ("case", "when", "then", "else", "end")
WHEN, THEN, ELSE, END = (pp.Suppress(_kw(w)) for w in _CASE_WORDS[1:])
_MISSING_THEN = "Malformed CASE expression: a WHEN branch is missing its THEN."
_WHEN_CLAUSE = pp.Group(WHEN + _need(expr, "Malformed CASE expression: a WHEN needs a condition.")
                        + _need(THEN, _MISSING_THEN)
                        + _need(expr, "Malformed CASE expression: a THEN needs a value."))
_CASE_TAIL = (pp.Group(pp.OneOrMore(_WHEN_CLAUSE))
              + pp.Group(pp.Optional(ELSE + _need(expr, "Malformed CASE expression: an ELSE needs a value.")))
              + _need(END, "Malformed CASE expression: missing END."))
_SEARCHED_CASE = pp.Suppress(_kw("case")) + pp.FollowedBy(WHEN) + pp.Group(pp.Empty()) + _CASE_TAIL
# A bare keyword-named simple-CASE operand (``CASE case WHEN …``) is ambiguous: no CASE.
_SIMPLE_CASE = (pp.Suppress(_kw("case")) + ~(_kw(*_CASE_WORDS) + WHEN)
                + pp.Group(expr) + pp.FollowedBy(WHEN) + _CASE_TAIL)


def _case_node(toks: List[Any]) -> Any:
    operand = toks[0][0] if len(toks[0]) else None
    branches = [(b[0], b[1]) for b in toks[1]]
    result = toks[2][0] if len(toks[2]) else Literal(value=None)
    for cond, value in reversed(branches):
        test = Cmp(op="==", left=operand, right=cond) if operand is not None else cond
        result = ScalarCall(name="iif", args=(test, value, result))
    return result


_CASE = _on(_SEARCHED_CASE | _SIMPLE_CASE, _case_node)

# -- CAST / EXTRACT / POSITION / SUBSTRING / TRIM ------------------------------

_TYPE_EXTRA_WORDS = ("precision", "varying", "with", "without", "time", "zone", "local", "unsigned", "signed")
_TYPE_WORD = _t(pp.Regex(r"[A-Za-z_][A-Za-z0-9_]*").set_name("type name"))
_TYPE_PARAMS = LPAR + _need(
    pp.DelimitedList(_sym(r"\d+", "type parameter")) + RPAR,
    "a type's parameters are whole numbers in parentheses, e.g. DECIMAL(10,2).",
)
_ARRAY_SUFFIX = _on(LBRACK + _need(RBRACK, "an array type is written <type>[], e.g. INT[]."), lambda _toks: "[]")
_TYPE_SPEC = (pp.Group(_TYPE_WORD + pp.ZeroOrMore(_kw(*_TYPE_EXTRA_WORDS)))
              + pp.Group(pp.Optional(_TYPE_PARAMS))
              + pp.Group(pp.ZeroOrMore(_kw(*_TYPE_EXTRA_WORDS)))
              + pp.Group(pp.ZeroOrMore(_ARRAY_SUFFIX)))


def _type_text(toks: List[Any]) -> str:
    head, params, tail, arrays = toks
    text = " ".join(w.upper() for w in head)
    if params:
        text += f"({','.join(params)})"
    if tail:
        text += " " + " ".join(w.upper() for w in tail)
    return text + "".join(arrays)


_on(_TYPE_SPEC, _type_text)
_CAST = ((pp.Suppress(_kw("cast")) | _kw("try_cast")) + LPAR
         + _need(expr, "CAST needs a value: CAST(x AS <type>).")
         + _need(pp.Suppress(_kw("as")), "CAST needs AS <type>: CAST(x AS <type>).")
         + _need(_TYPE_SPEC, "CAST needs a type after AS.")
         + _need(RPAR, "CAST(x AS <type>) is missing its ')'."))


def _cast_node(toks: List[Any]) -> Cast:
    try_ = len(toks) == 3
    return Cast(source=toks[-2], type_text=toks[-1], try_=try_)


_on(_CAST, _cast_node)

_EXTRACT = (pp.Suppress(_kw("extract")) + LPAR + (_STRING | _BARE) + pp.Suppress(_kw("from"))
            + expr + RPAR)


def _extract_node(toks: List[Any]) -> ScalarCall:
    part, value = toks
    word = part.value if isinstance(part, Literal) else part.name
    return ScalarCall(name="date_part", args=_date_args(
        name="date_part", args=(Literal(value=word), value), original=_STATE.text,
    ))


_on(_EXTRACT, _extract_node)

_RETURNING_TYPES = frozenset({"INT", "DOUBLE", "BOOLEAN", "DATE", "TIMESTAMP", "TEXT"})
_JSON_VALUE_RETURNING = (pp.Suppress(_kw("json_value")) + LPAR + expr + COMMA + expr + pp.Suppress(_kw("returning"))
                         + _need(_TYPE_SPEC, "RETURNING needs a type: INT, DOUBLE, BOOLEAN, DATE, TIMESTAMP or TEXT.")
                         + _need(RPAR, "json_value(x, path RETURNING <type>) is missing its ')'."))


def _json_value_returning(toks: List[Any]) -> Cast:
    _spelled("json_value(… RETURNING …)")
    value, path, type_text = toks
    if type_text not in _RETURNING_TYPES:
        raise _Problem(f"json_value() RETURNING {type_text} is not supported; use one of {', '.join(sorted(_RETURNING_TYPES))}.")
    return Cast(source=ScalarCall(name="json_value", args=(value, path)), type_text=type_text, try_=True)


_on(_JSON_VALUE_RETURNING, _json_value_returning)
_POSITION = _on((pp.Suppress(_kw("position")) + LPAR + _concat_level + pp.Suppress(_kw("in")) + expr + RPAR), lambda toks: ScalarCall(name="instr", args=(toks[1], toks[0])))
_SUBSTRING = _on((pp.Suppress(_kw("substring")) + LPAR + expr + pp.Suppress(_kw("from")) + expr
              + pp.Optional(pp.Suppress(_kw("for")) + expr) + RPAR), lambda toks: _spelled_call("SUBSTRING(… FROM …)", ScalarCall(name="substr", args=tuple(toks))))
_TRIM_FORM = (_kw("trim") + LPAR + _kw("both", "leading", "trailing")) + _fail(
    "TRIM(BOTH | LEADING | TRAILING …) is not supported; use trim(x), ltrim(x) or rtrim(x).",
)

# -- typed literals, intervals, clock keywords ----------------------------------

#: Typed-literal keywords → their literal kind (Ossie's ``TIMESTAMP_NTZ`` is SLayer's naive ``TIMESTAMP``).
_TEMPORAL_KINDS = {"date": "date", "timestamp": "timestamp", "timestamp_ntz": "timestamp", "time": "time"}
_TEMPORAL = _on((_kw(*_TEMPORAL_KINDS) + _STRING),
                lambda toks: TemporalLiteral(kind=_TEMPORAL_KINDS[toks[0].lower()], text=toks[1].value))
_ZONE_WORDS = _kw("time") + _kw("zone")
# Postgres spellings: a zoned literal is the cast of its text; ``without time zone`` is the plain timestamp.
_ZONED = _on(((_kw("timestamptz") | (_kw("timestamp") + _kw("with") + _ZONE_WORDS)) + _STRING),
             lambda toks: Cast(source=toks[-1], type_text="TIMESTAMPTZ"))
_UNZONED = _on((_kw("timestamp") + _kw("without") + _ZONE_WORDS + _STRING),
               lambda toks: TemporalLiteral(kind="timestamp", text=toks[-1].value))
_UNIT_WORDS = frozenset(g.value for g in TimeGranularity)


def _unit_of(word: str) -> Optional[str]:
    low = word.lower()
    if low in _UNIT_WORDS:
        return low
    if low.endswith("s") and low[:-1] in _UNIT_WORDS:
        return low[:-1]
    return None


def _is_unit(toks: pp.ParseResults) -> bool:
    raw = _first(toks)
    return raw.isascii() and _unit_of(raw) is not None


_UNIT = _t(pp.Regex(_RUN).add_condition(_is_unit))
_INTERVAL = (pp.Suppress(_kw("interval")) + (_STRING | _NUMBER) + pp.Optional(_UNIT))


def _statement_placeholder(value: Any) -> bool:
    """A string that is one ``{name}``, read inside a statement: a value native text binds before it validates it."""
    return _STATE.statement and isinstance(value, str) and re.fullmatch(r"\{" + _VAR_NAME + r"\}", value) is not None


def _interval_count(text: str) -> Literal:
    if _statement_placeholder(text.strip()):
        return Literal(value=text.strip())
    if not re.fullmatch(r"[+-]?\d+", text.strip()):
        raise _Problem(f"an interval count must be a whole number; got {text.strip()!r}.")
    return Literal(value=Decimal(int(text)))


def _interval_node(toks: List[Any]) -> ScalarCall:
    _spelled("INTERVAL literal")
    quantity = toks[0]
    unit_word = toks[1] if len(toks) > 1 else None
    if isinstance(quantity.value, str):
        pieces = quantity.value.split()
    else:
        pieces = [str(quantity.value)]
    if unit_word is not None:
        pieces.append(unit_word)
    if len(pieces) > 2 and len(pieces) % 2 == 0 and unit_word is None:
        chain = " ".join(f"+ INTERVAL '{n} {u}'" for n, u in zip(pieces[::2], pieces[1::2]))
        raise _Problem(f"an interval literal names one unit; write a chain: x {chain}.")
    if len(pieces) != 2:
        raise _Problem(
            "write an interval literal as INTERVAL '<n> <unit>', INTERVAL '<n>' <unit> or INTERVAL <n> <unit>."
        )
    count, word = pieces
    unit = _unit_of(word)
    if unit is None:
        accepted = ", ".join(g.value for g in TimeGranularity)
        raise _Problem(f"unknown interval unit {word!r}; accepted: {accepted}.")
    node = ScalarCall(name="interval", args=(_interval_count(count), Literal(value=unit)))
    if _STATE.portable is not None:
        _STATE.portable.intervals[id(node)] = node
    return node


_on(_INTERVAL, _interval_node)
_CLOCK_KEYWORDS = {"current_date": "current_date", "current_timestamp": "now", "current_time": "current_time"}
_CLOCK = _on((_kw(*_CLOCK_KEYWORDS) + ~pp.FollowedBy(LPAR)), lambda toks: ScalarCall(name=_CLOCK_KEYWORDS[toks[0].lower()]))

# -- primary, postfix ----------------------------------------------------------

_PAREN = _on(LPAR + expr + RPAR, lambda toks: _Parenthesised(toks[0]))
_PLACEHOLDER_ATOM = _PLACEHOLDER.copy().set_parse_action(_placeholder_node)
# ``$N``: read only in a statement's expression, where the statement reader writes each ``?`` as its ``$N``.
_POSITIONAL_ATOM = _on(_t(pp.Regex(r"\$\d+").set_name("placeholder")).add_condition(lambda: _STATE.statement_spellings),
                       lambda toks: Positional(number=int(toks[0][1:])))
_KEYWORD_LED = pp.FollowedBy(pp.Regex(
    r"(?i:case|cast|try_cast|extract|position|substring|trim|date|timestamp|timestamp_ntz|timestamptz|time|interval"
    r"|current_date"
    r"|current_timestamp|current_time"
    r"|json_value)(?![A-Za-z0-9_])"
)) + (_CASE | _CAST | _EXTRACT | _POSITION | _SUBSTRING | _TRIM_FORM | _ZONED | _UNZONED | _TEMPORAL | _INTERVAL | _CLOCK
      | _JSON_VALUE_RETURNING)
_ARRAY = _on((LBRACK + _SEQ_ITEMS + RBRACK), lambda toks: ArrayLit(elements=tuple(toks[0])))
_ATOM = (_KEYWORD_LED | _CONSTANT | _PLACEHOLDER_ATOM | _POSITIONAL_ATOM | _NUMBER | _STRING | _PAREN | _ARRAY
         | _CALL_ATOM | _COLON_AGG | _REF)

class _FilterClause:
    """A ``FILTER (WHERE condition)`` clause while its primary reads, with its offsets."""

    __slots__ = ("condition", "condition_span", "end", "start")

    def __init__(self, toks: List[Any]) -> None:
        self.start, (condition_start, (self.condition,), condition_end), self.end = toks
        self.condition_span = (condition_start, condition_end)


_FILTER_CLAUSE = _on(pp.Located(
    pp.Suppress(_kw("filter")) + LPAR
    + _need(pp.Suppress(_kw("where")), "FILTER needs (WHERE <condition>).")
    + _need(pp.Located(expr), "FILTER (WHERE …) needs a condition.")
    + _need(RPAR, "FILTER (WHERE <condition>) is missing its ')'.")), _FilterClause)


_OVER = pp.Suppress(_kw("over") + pp.FollowedBy(LPAR))
_WINDOW_FORM = "a window is OVER ([PARTITION BY …] [ORDER BY …] [ROWS|RANGE frame])."
# ``EXCLUDING`` heads the keys only where a key follows it; else it is a field named excluding.
_EXCLUDING = _on(_kw("excluding").add_condition(_in_statement)
                 + ~pp.FollowedBy(_sym(r"[,)]", "',' or ')'") | _kw("order", "rows", "range")),
                 lambda _toks: _Marker())
_PARTITION = _on(
    pp.Suppress(_kw("partition")) + _need(pp.Suppress(_kw("by")), "PARTITION needs BY.")
    + pp.Optional(_EXCLUDING) + _need(pp.Group(pp.DelimitedList(expr)), "PARTITION BY needs a value."),
    lambda toks: ("excluding" if isinstance(toks[0], _Marker) else "partition", tuple(toks[-1])),
)


def _frame_bound(toks: List[Any]) -> Tuple[str, Optional[Decimal]]:
    head, side = toks[0], toks[-1].lower()
    if not isinstance(head, Literal):
        return (f"{head.lower()} {side}", None)
    value = head.value
    if not isinstance(value, Decimal) or value != value.to_integral_value():
        raise _Problem("a frame offset is a whole number, e.g. ROWS BETWEEN 6 PRECEDING AND CURRENT ROW.")
    # Kept a Decimal: ``int()`` of ``1e1000000000`` would allocate its billion digits.
    return (side, value)


_SIDE = _need(_kw("preceding", "following"), "a frame bound ends in PRECEDING or FOLLOWING.")
_BOUND = _on(
    (_kw("unbounded") + _SIDE) | (_kw("current") + _need(_kw("row"), "CURRENT needs ROW.")) | (_NUMBER + _SIDE),
    _frame_bound,
)
_NEED_BOUND = _need(_BOUND, "a frame bound is UNBOUNDED PRECEDING, n PRECEDING, CURRENT ROW, n FOLLOWING or UNBOUNDED "
                            "FOLLOWING.")
_FRAME = _on(
    _kw("rows", "range") + (
        (pp.Suppress(_kw("between")) + _NEED_BOUND + _need(pp.Suppress(_kw("and")), "BETWEEN needs AND.")
         + _NEED_BOUND)
        | _NEED_BOUND
    ),
    lambda toks: WindowFrame(unit=toks[0].lower(), start=toks[1], end=toks[2] if len(toks) > 2 else None),
)


class _Window:
    """A parsed ``OVER (…)`` clause, applied to its call in ``_primary_node``."""

    __slots__ = ("partition", "excluding", "order", "frame")

    def __init__(self, items: List[Any]) -> None:
        parts = {i[0]: i[1] for i in items if isinstance(i, tuple)}
        self.excluding = "excluding" in parts
        self.partition: Tuple[Any, ...] = parts.get("excluding", parts.get("partition", ()))
        self.order: Tuple[OrderItem, ...] = parts.get("order", ())
        self.frame = next((i for i in items if isinstance(i, WindowFrame)), None)


_WINDOW = _on(
    _OVER + LPAR + pp.Optional(_PARTITION) + pp.Optional(_ORDER) + pp.Optional(_FRAME) + _need(RPAR, _WINDOW_FORM),
    _Window,
)


class _WithinGroup:
    """A parsed ``WITHIN GROUP (ORDER BY x)``: the ordered value of an ordered-set aggregate."""

    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value = value


_WITHIN_GROUP = _on(
    pp.Suppress(_kw("within")) + pp.Suppress(_kw("group")) + LPAR + pp.Suppress(_kw("order")) + pp.Suppress(_kw("by"))
    + _need(expr, f"{_ORDERED_SET_ONLY}.") + pp.Optional(pp.Suppress(_kw("asc")))
    + _need(RPAR, f"{_ORDERED_SET_ONLY}."),
    lambda toks: _WithinGroup(value=toks[0]),
)
_PRIMARY = pp.Located(
    _ATOM + pp.Optional(_WITHIN_GROUP) + pp.Group(pp.ZeroOrMore(pp.Group(_FILTER_CLAUSE))) + pp.Optional(_WINDOW))


def _ordered_set(call: Any, within: _WithinGroup) -> AggCall:
    """SQL ``PERCENTILE_CONT|DISC(p) WITHIN GROUP (ORDER BY x)`` as ``percentile|percentile_disc(x, p=p)``."""
    name = call.words[0].name.lower() if isinstance(call, _PendingCall) and len(call.words) == 1 else None
    if name not in _ORDERED_SET_CALLS or call.order is not None or (isinstance(call, _PendingCall) and call.per):
        raise _Problem(f"{_ORDERED_SET_ONLY}.")
    try:
        args, _, distinct = _split_args(call.items, call=name)
    except _Problem:
        raise _Problem(f"{_ORDERED_SET_ONLY}.") from None
    if distinct or len(args) != 1 or isinstance(args[0], NamedArg):
        raise _Problem(f"{_ORDERED_SET_ONLY}.")
    return AggCall(source=within.value, agg=_ORDERED_SET_CALLS[name], args=(NamedArg(name="p", value=args[0]),))


def _is_window_function(node: Any) -> bool:
    return (isinstance(node, _PendingCall) and len(node.words) == 1 and not node.words[0].quoted
            and node.words[0].name.lower() in WINDOW_FUNCTION_ARITIES)


def _window_function(call: _PendingCall) -> ScalarCall:
    """An Ossie ranking or offset call under ``OVER``, undispatched."""
    word = call.words[0]
    name = word.name.lower()
    if call.per:
        raise _Problem(f"{_PER_ONLY}.")
    if call.order is not None:
        raise _Problem(f"{_CALL_ORDER_ONLY}.")
    args, _, distinct = _split_args(call.items, call=word.name)
    if distinct:
        raise _Problem(f"{_DISTINCT_ONLY}.")
    _reject_bare_star_args(args, (), func_name=word.name, original=_STATE.text)
    low, high = WINDOW_FUNCTION_ARITIES[name]
    if not low <= len(args) <= high or any(isinstance(a, NamedArg) for a in args):
        counts = f"{low}" if low == high else f"{low} to {high}"
        raise _Problem(f"{word.name.upper()} takes {counts} positional argument(s), got {len(args)}.")
    minimum = _WINDOW_LITERAL_ARGS.get(name)
    if minimum is not None and len(args) > minimum[0] and not _whole_at_least(args[minimum[0]], minimum[1]):
        raise _Problem(f"{word.name.upper()}'s {minimum[2]} is a whole-number literal of at least {minimum[1]}.")
    _record_call(call)
    return ScalarCall(name=name, args=args, written=word.name)


#: Window functions with a literal argument: its position, its least value and what it is.
_WINDOW_LITERAL_ARGS: Mapping[str, Tuple[int, int, str]] = MappingProxyType({
    "ntile": (0, 1, "bucket count"), "nth_value": (1, 1, "position"),
    "lag": (1, 0, "offset"), "lead": (1, 0, "offset"),
})
_UNBOUNDED_PRECEDING = "unbounded preceding"
_UNBOUNDED_FOLLOWING = "unbounded following"
_BOUND_ORDER = {_UNBOUNDED_PRECEDING: 0, "preceding": 1, "current row": 2, "following": 3, _UNBOUNDED_FOLLOWING: 4}


def _whole_at_least(node: Any, least: int) -> bool:
    if isinstance(node, Placeholder):
        return True  # judged again once its variable is bound
    value = node.value if isinstance(node, Literal) else None
    return (isinstance(value, Decimal) and not isinstance(value, bool) and value == value.to_integral_value()
            and value >= least)


def _check_frame(frame: WindowFrame, *, order: Tuple[OrderItem, ...]) -> None:
    """A frame's bounds in order, a single bound not FOLLOWING, a RANGE offset over exactly one order key."""
    start, end = frame.start, frame.end
    if end is None and start[0] in ("following", _UNBOUNDED_FOLLOWING):
        raise _Problem(f"a frame's single bound is its start, so it cannot be FOLLOWING; write "
                       f"{frame.unit.upper()} BETWEEN … AND … FOLLOWING.")
    if end is not None:
        rank_start, rank_end = _BOUND_ORDER[start[0]], _BOUND_ORDER[end[0]]
        first, last = start[1] or Decimal(0), end[1] or Decimal(0)
        backwards = (rank_start > rank_end or start[0] == _UNBOUNDED_FOLLOWING or end[0] == _UNBOUNDED_PRECEDING
                     or (rank_start == rank_end and start[0] == "preceding" and first < last)
                     or (rank_start == rank_end and start[0] == "following" and first > last))
        if backwards:
            raise _Problem("a window frame's bounds are out of order: its start comes after its end.")
    offset = any(b is not None and b[1] is not None for b in (start, end))
    if frame.unit == "range" and offset and len(order) != 1:
        raise _Problem(f"a RANGE frame with an offset orders by exactly one key, got {len(order)}.")


class _Parenthesised:
    """A parenthesised expression while its primary reads: a ``FILTER`` after it filters the whole term."""

    def __init__(self, node: Any) -> None:
        self.node = node


def _primary_node(located: List[Any]) -> Any:
    node = _primary_tree(located)
    if _STATE.portable is not None:
        _STATE.portable.note(node, start=located[0], end=located[2])
    return node


def _primary_tree(located: List[Any]) -> Any:
    start, toks, _end = located
    window = toks[-1] if isinstance(toks[-1], _Window) else None
    items = toks[:-1] if window is not None else toks
    parenthesised = isinstance(items[0], _Parenthesised)
    if parenthesised:
        items = [items[0].node, *items[1:]]
    if window is not None and not isinstance(items[0], _PendingCall):
        raise _Problem("OVER (…) applies only to a function call, e.g. ROW_NUMBER() OVER (ORDER BY x).")
    if window is not None and len(items) == 2 and _is_window_function(items[0]):
        node = _window_function(items[0])
    else:
        node = _ordered_set(items[0], items[1]) if len(items) == 3 else _resolve(items[0])
    node = _with_filters(node, items[-1], parenthesised=parenthesised, start=start)
    if window is None:
        return node
    if isinstance(node, AggCall) and node.agg.lower() == "percentile" and not node.args and not node.kwargs:
        raise _Problem("a windowed percentile takes its fraction: PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x) OVER (…).")
    if window.frame is not None:
        _check_frame(window.frame, order=window.order)
    partition = tuple(partition_member(p) for p in window.partition)
    return WindowCall(function=node, partition=partition, order=window.order, frame=window.frame,
                      excluding=window.excluding)


def _with_filters(node: Any, clauses: List[Any], *, parenthesised: bool, start: int) -> Any:
    """An aggregation call takes its own clause; any other term, a parenthesised call included, is ``Filtered``."""
    for (clause,) in clauses:
        if isinstance(node, AggCall) and not parenthesised:
            if node.filter is not None:
                raise _Problem("an aggregation takes one FILTER (WHERE …) clause.")
            node = node.model_copy(update={"filter": clause.condition})
        else:
            node = Filtered(operand=node, condition=clause.condition)
            if _STATE.filtered is not None:
                _STATE.filtered[id(node)] = (node, FilteredSpan(
                    operand=_trimmed(start, clause.start), condition=_trimmed(*clause.condition_span),
                    whole=(start, clause.end)))
        parenthesised = False
    return node


def _trimmed(start: int, end: int) -> Tuple[int, int]:
    """``(start, end)`` without the trailing whitespace of the text being parsed."""
    return start, start + len(_STATE.text[start:end].rstrip())


_on(_PRIMARY, _primary_node)


class _Respelling(BaseModel):
    """A construct ``respell_portable`` rewrites: its whole span, its base or cast operand's, and a cast's type's."""

    model_config = ConfigDict(frozen=True)

    whole: Tuple[int, int]
    inner: Tuple[int, int]
    type_span: Optional[Tuple[int, int]] = None


class _PortableSpans:
    """Per-parse spans for ``respell_portable``: each arithmetic operand's, the ``INTERVAL`` literals read, and the
    interval arithmetic and ``::`` casts to respell, all keyed by node id."""

    def __init__(self, masked: str) -> None:
        self.masked = masked
        self.spans: Dict[int, Tuple[Any, Tuple[int, int]]] = {}
        self.intervals: Dict[int, Any] = {}
        self.constructs: Dict[int, Tuple[Any, _Respelling]] = {}

    def span(self, node: Any) -> Optional[Tuple[int, int]]:
        found = self.spans.get(id(node))
        return found[1] if found is not None and found[0] is node else None

    def note(self, node: Any, *, start: int, end: int) -> None:
        """``node`` at ``[start, end)``, trailing whitespace and comments trimmed."""
        self.spans[id(node)] = (node, (start, start + len(self.masked[start:end].rstrip())))

    def joined(self, node: Any, *, first: Any, last: Any) -> Optional[Tuple[int, int]]:
        """Note ``node`` from ``first``'s start to ``last``'s end; its span, when both are known."""
        a, b = self.span(first), self.span(last)
        if a is None or b is None:
            return None
        self.spans[id(node)] = (node, (a[0], b[1]))
        return a[0], b[1]

    def written_interval(self, node: Any) -> bool:
        """Whether ``node`` is an ``INTERVAL`` literal read here, alone or scaled by ``*``."""
        def literal(n: Any) -> bool:
            return _is_interval(n) and self.intervals.get(id(n)) is n
        return literal(node) or (isinstance(node, Arith) and node.op == "*" and (literal(node.left) or literal(node.right)))

    def arith(self, node: Any, *, left: Any, right: Any) -> None:
        whole = self.joined(node, first=left, last=right)
        if whole is None or not (isinstance(node, ScalarCall) and node.name == "date_add"):
            return
        base = right if self.written_interval(left) else left
        inner = self.span(base)
        if inner is not None and self.written_interval(left if base is right else right):
            self.constructs[id(node)] = (node, _Respelling(whole=whole, inner=inner))

    def cast(self, node: Any, *, operand: Any, type_span: Tuple[int, int]) -> None:
        inner = self.span(operand)
        if inner is None:
            return
        written = self.masked[type_span[0]:type_span[1]]
        start = type_span[0] + len(written) - len(written.lstrip())
        whole = (inner[0], type_span[0] + len(written.rstrip()))
        self.spans[id(node)] = (node, whole)
        self.constructs[id(node)] = (node, _Respelling(whole=whole, inner=inner, type_span=(start, whole[1])))


def _fold_casts(node: Any, casts: Sequence["_CastTo"]) -> Any:
    _spelled("::")
    for cast_to in casts:
        operand, node = node, Cast(source=node, type_text=str(cast_to))
        if _STATE.portable is not None:
            _STATE.portable.cast(node, operand=operand, type_span=cast_to.span)
    return node


def _signed(toks: Sequence[Sequence[Any]]) -> Any:
    sign, node = toks[0]
    start = cast(_Op, sign).start
    if sign != "-":
        return node
    signed = UnaryOp(op="-", operand=node)
    table = _STATE.portable
    if table is not None and (span := table.span(node)) is not None:
        table.spans[id(signed)] = (signed, (start, span[1]))
    return signed


def _pow(toks: Sequence[Sequence[Any]]) -> Any:
    _spelled("**")
    left, right = toks[0]
    node = ScalarCall(name="pow", args=(left, right))
    if _STATE.portable is not None:
        _STATE.portable.joined(node, first=left, last=right)
    return node


def _fold_arith(toks: Sequence[Sequence[Any]]) -> Any:
    items = list(toks[0])
    node = items[0]
    for op, right in zip(items[1::2], items[2::2]):
        left = node
        node = _interval_as_date_add(op=op, left=left, right=right) or Arith(op=op, left=left, right=right)
        if _STATE.portable is not None:
            _STATE.portable.arith(node, left=left, right=right)
    return node


def _bare_arrow() -> str:
    return (f"'->' yields a JSON value, which {_reader('Mode B')} does not read; end the chain with ->> to read the "
            f"value as text, e.g. payload -> 'a' ->> 'b'.")


def _arrow_steps(operand: Any) -> Tuple[Any, ...]:
    """The path steps one ``->`` / ``->>`` operand adds: a ``'$…'`` path, a key, or an array index."""
    value = operand.value if isinstance(operand, Literal) else None
    try:
        if isinstance(value, str):
            return parse_json_path(value).steps if value.startswith("$") else (check_key(value),)
    except JsonPathError as e:
        raise _Problem(f"{e}.") from None
    if isinstance(value, Decimal) and value == value.to_integral_value() and value >= 0:
        return (int(value),)
    raise _Problem(
        "the right operand of -> / ->> must be a literal key ('a'), a non-negative array index (0) or a "
        "'$…' path."
    )


def _fold_concat(toks: Sequence[Sequence[Any]]) -> Any:
    """``||`` concatenation and ``->`` / ``->>`` JSON reads share one left-associative level, as in Postgres."""
    items = list(toks[0])
    node = items[0]
    chain: Optional[Tuple[Any, Tuple[Any, ...]]] = None
    for op, right in zip(items[1::2], items[2::2]):
        if op == "||":
            if chain is not None:
                raise _Problem(_bare_arrow())
            node = ScalarCall(name="concat", args=(node, right))
            continue
        _spelled(op)
        base, steps = chain if chain is not None else (node, ())
        steps = (*steps, *_arrow_steps(right))
        if op == "->":
            chain = (base, steps)
        else:
            node, chain = ScalarCall(name="json_value", args=(base, Literal(value=json_path_text(steps)))), None
    if chain is not None:
        raise _Problem(_bare_arrow())
    return node


class _Op(str):
    """An operator token in a flat operand/operator sequence, with its offset."""

    start = 0


class _CastTo(str):
    """A ``::`` cast's type, trailing its operand in a flat sequence, with its offsets."""

    span = (0, 0)


def _op_at(loc: int, toks: pp.ParseResults) -> _Op:
    op = _Op(str(toks[0]).lower())
    op.start = loc
    return op


def _cast_to(toks: pp.ParseResults) -> _CastTo:
    start, value, end = toks
    cast_to = _CastTo(value[0])
    cast_to.span = (start, end)
    return cast_to


def _op(element: pp.ParserElement) -> pp.ParserElement:
    return element.add_parse_action(lambda _s, loc, toks: _op_at(loc, toks))


#: ``(kind, operators, fold)``; an ``operand`` level's "operators" is the marker type of its trailing tokens.
_Level = Tuple[str, Any, Callable[..., Any]]


class _SequenceFold:
    """Folds a flat ``prefix* operand tail* (op prefix* operand tail*)*`` run by a level table, loosest first."""

    def __init__(self, items: List[Any], levels: Sequence[_Level]) -> None:
        self.items, self.pos = items, 0
        kinds: Dict[str, Callable[..., Any]] = {
            "left": partial(self._infix, keep_ops=True), "nary": partial(self._infix, keep_ops=False),
            "prefix": self._prefix, "right": self._right, "operand": self._operand,
        }
        # partial adds no Python frame, so each level costs one frame of recursion.
        self.levels = [partial(kinds[kind], k, ops, fold) for k, (kind, ops, fold) in enumerate(levels)]

    def _at(self, ops: Set[str]) -> bool:
        return self.pos < len(self.items) and isinstance(self.items[self.pos], _Op) and self.items[self.pos] in ops

    def _take(self) -> Any:
        self.pos += 1
        return self.items[self.pos - 1]

    def _operand(self, _k: int, marker: type, fold: Callable[..., Any]) -> Any:
        node = self._take()
        tail = []
        while self.pos < len(self.items) and isinstance(self.items[self.pos], marker):
            tail.append(self._take())
        return fold(node, tail) if tail else node

    def _prefix(self, k: int, ops: Set[str], fold: Callable[..., Any]) -> Any:
        prefixes = []
        while self._at(ops):
            prefixes.append(self._take())
        node = self.levels[k + 1]()
        for prefix in reversed(prefixes):
            node = fold([[prefix, node]])
        return node

    def _right(self, k: int, ops: Set[str], fold: Callable[..., Any]) -> Any:
        left = self.levels[k + 1]()
        if not self._at(ops):
            return left
        self._take()
        return fold([[left, self.levels[k - 1]()]])  # the prefix level above: 2 ** -1

    def _infix(self, k: int, ops: Set[str], fold: Callable[..., Any], *, keep_ops: bool) -> Any:
        run = [self.levels[k + 1]()]
        while self._at(ops):
            op = str(self._take())
            run.extend((op, self.levels[k + 1]()) if keep_ops else (self.levels[k + 1](),))
        return run[0] if len(run) == 1 else fold([run])


def _fold_levels(items: List[Any], levels: Sequence[_Level]) -> Any:
    return _SequenceFold(items, levels).levels[0]()


def _sequence(element: pp.ParserElement, levels: Sequence[_Level]) -> pp.ParserElement:
    return element.set_parse_action(lambda toks: _fold_levels(list(toks), levels))


_FLOORDIV = _sym("//", "'//'") + _fail("'//' is not an operator; use div(a, b) or floor(a / b).")
_PIPE = _sym(r"\|(?!\|)", "'|'") + _fail("'|' is not an operator; use || to concatenate strings.")
_SIGN = _op(_sym(r"\+|-(?!>)", "'-' or '+'"))
_CAST = (DCOLON + pp.Located(_need(_TYPE_SPEC, "'::' needs a type."))).add_parse_action(_cast_to)
_ARITH_OP = _op(_FLOORDIV | _sym(r"\*\*|\*(?!\*)|/(?!/)|%|\+|-(?!>)|\|\||->>|->", "operator") | _PIPE)
_ARITH_LEVELS: Tuple[_Level, ...] = (
    ("left", {"||", "->", "->>"}, _fold_concat),
    ("left", {"+", "-"}, _fold_arith),
    ("left", {"*", "/", "%"}, _fold_arith),
    ("prefix", {"+", "-"}, _signed),
    ("right", {"**"}, _pow),
    ("operand", _CastTo, _fold_casts),
)
_ARITH_OPERAND = pp.ZeroOrMore(_SIGN) + _PRIMARY + pp.ZeroOrMore(_CAST)
# ``~_ARITH_OP``: an operator with no operand after it fails the level instead of ending it.
_concat_level <<= _sequence(_ARITH_OPERAND + pp.ZeroOrMore(_ARITH_OP + _ARITH_OPERAND) + ~_ARITH_OP, _ARITH_LEVELS)

# -- comparison level ----------------------------------------------------------

_CMP_OPS = {"=": "==", "==": "==", "<>": "!=", "!=": "!=", "<": "<", "<=": "<=", ">": ">", ">=": ">="}
_IS = pp.Suppress(_kw("is"))
_NOT_FLAG = _on(pp.Optional(_kw("not")), lambda toks: bool(len(toks)))


class _Suffix:
    """A comparison-level suffix: builds the predicate node from its left operand."""

    __slots__ = ("build",)

    def __init__(self, build) -> None:
        self.build = build


def _suffix(element: pp.ParserElement, build) -> pp.ParserElement:
    return _on(element, lambda toks: _Suffix(lambda left: build(left, toks)))


def _is_op(negate: bool) -> str:
    return _IS_NOT if negate else "is"


def _negated(node: Any, negate: bool) -> Any:
    return UnaryOp(op="not", operand=node) if negate else node


def _truth_test(left: Any, toks: List[Any]) -> Any:
    _spelled("IS TRUE / IS FALSE")
    negate, word = toks[0], toks[1].lower()
    known = Cmp(op=_is_op(True), left=left, right=Literal(value=None))
    test = BoolOp(op="and", operands=(known, left if word == "true" else UnaryOp(op="not", operand=left)))
    return _negated(test, negate)


def _regex_operator(left: Any, toks: List[Any]) -> Any:
    """``~`` / ``~*`` / ``!~`` / ``!~*`` as ``[NOT] regexp_like(left, p[, 'i'])``."""
    op, pattern = toks
    _spelled(op)
    flags = (Literal(value="i"),) if op.endswith("*") else ()
    return _negated(ScalarCall(name="regexp_like", args=(left, pattern, *flags)), op.startswith("!"))


class _ListItems:
    """An ``IN`` right-hand side of lists: each item is one list the left side may equal."""

    __slots__ = ("items",)

    def __init__(self, items: List[Any]) -> None:
        self.items = items


def _in_rhs_elements(items: List[Any]) -> TupleLit | _ListItems:
    if not items:
        raise _Problem(
            "an empty list is not allowed on the right-hand side of in / not in (dialect-dependent SQL); "
            "use a non-empty literal list."
        )
    if any(isinstance(item, ArrayLit) for item in items):
        if not all(isinstance(item, (ArrayLit, Placeholder, Positional)) for item in items):
            raise _Problem(
                "the right-hand side of in / not in mixes lists with scalars; write every item as a list, "
                "e.g. tags in (['a'], ['b', 'c'])."
            )
        return _ListItems(items)
    elements = [_in_scalar_item(item) for item in items]
    if _STATE.statement and len(elements) > 1 and not any(isinstance(item, Positional) for item in elements):
        # A statement's placeholder stands for one item of the list, bound as a native query's is.
        return TupleLit(elements=tuple(cast(Literal | TemporalLiteral | Placeholder, item) for item in elements))
    if any(isinstance(item, (Placeholder, Positional)) for item in elements):
        # Each variable's value decides once bound whether its item is a list or a scalar.
        return _ListItems(elements)
    return TupleLit(elements=tuple(cast(Literal | TemporalLiteral, item) for item in elements))


def _in_scalar_item(item: Any) -> Literal | TemporalLiteral | Placeholder | Positional:
    if (isinstance(item, UnaryOp) and item.op == "-" and isinstance(item.operand, Literal)
            and isinstance(item.operand.value, Decimal)):
        item = Literal(value=-item.operand.value)
    if isinstance(item, TemporalLiteral) and item.kind == "time":
        return item
    if not isinstance(item, (Literal, Placeholder, Positional)):
        raise _Problem(
            "every element on the right-hand side of in / not in must be a literal (string, number, boolean or "
            f"TIME '…'); got {type(item).__name__}."
        )
    return item


class _ListExpression:
    """An unparenthesised ``IN`` right-hand side: the list the left side is a member of."""

    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value = value


class _OneExpression:
    """``IN (e)`` with one non-literal item, ``e`` as written; refused, naming ``IN e``."""

    __slots__ = ("text",)

    def __init__(self, text: str) -> None:
        self.text = text


def _list_membership(value: Any, left: Any, *, spelling: str) -> ScalarCall:
    """``left IN value`` / ``left = ANY(value)``: list-only ``contains``."""
    return ScalarCall(name="contains", args=(value, left), list_membership=spelling)


def _parenthesised_in_rhs(s: str, toks: pp.ParseResults) -> Any:
    start, inner, end = toks.as_list()
    items = list(inner[0])
    if len(items) == 1 and not isinstance(items[0], (ArrayLit, Placeholder, Positional, TemporalLiteral)):
        try:
            _in_scalar_item(items[0])
        except _Problem:
            return _OneExpression(text=s[start:end].strip()[1:-1].strip())
    return _in_rhs_elements(items)


def _in_comparison(left: Any, negate: bool, right: Any) -> Any:
    """``L IN (M1, M2)`` over lists is ``L = M1 OR L = M2``; ``L IN y`` is list membership."""
    if isinstance(right, _OneExpression):
        membership = f"{canonical_metric_text(left)} {_NOT_IN if negate else 'in'} {right.text}"
        raise _Problem(
            "the right-hand side of in / not in in parentheses must be literals, e.g. status in ('a', 'b'); for "
            f"membership in a list, write it without parentheses: {membership}."
        )
    if isinstance(right, _ListExpression):
        _spelled("IN <list>")
        return _negated(_list_membership(right.value, left, spelling="NOT IN" if negate else "IN"), negate)
    if not isinstance(right, _ListItems):
        node = Cmp(op=_NOT_IN if negate else "in", left=left, right=right)
        return _written_comparison(node) if isinstance(right, TupleLit) else node
    equalities = tuple(Cmp(op="==", left=left, right=item) for item in right.items)
    return _negated(equalities[0] if len(equalities) == 1 else BoolOp(op="or", operands=equalities), negate)


_IN_LIST = ((LPAR + _PLACEHOLDER_ATOM + RPAR)
            | _PLACEHOLDER_ATOM
            | pp.Located(LPAR + _SEQ_ITEMS + RPAR).set_parse_action(lambda s, _loc, toks: _parenthesised_in_rhs(s, toks))
            | _on((LBRACK + _SEQ_ITEMS + RBRACK), lambda toks: _spelled_call("IN […]", _in_rhs_elements(list(toks[0]))))
            | _STRING.copy().add_parse_action(lambda: _spelled("IN '…'"))
            | _on(pp.Group(_concat_level), lambda toks: _ListExpression(toks[0][0]))
            | _fail("the right-hand side of in / not in must be a literal list, e.g. status in ('a', 'b'), or a list, "
                    "e.g. 'a' in tags."))

_CMP_SUFFIX = (
    # SQL ``v = ANY(list)`` is list membership.
    _suffix(_sym(r"==|=", "comparison") + pp.Suppress(_kw("any")) + LPAR + _concat_level + RPAR,
            lambda left, t: _spelled_call("= ANY(…)", _list_membership(t[1], left, spelling="= ANY")))
    | _suffix(_sym(r"==|!=|<>|<=|>=|=|<|>", "comparison") + _concat_level,
            lambda left, t: _written_comparison(Cmp(op=_CMP_OPS[t[0]], left=left, right=t[1], single_eq=t[0] == "=")))
    | _suffix(_IS + _NOT_FLAG + pp.Suppress(_kw("distinct")) + pp.Suppress(_kw("from")) + _concat_level,
              lambda left, t: Cmp(op="is not distinct from" if t[0] else "is distinct from", left=left, right=t[1]))
    | _suffix(_IS + _NOT_FLAG + pp.Suppress(_kw("null") | pp.Regex(r"None\b")),
              lambda left, t: Cmp(op=_is_op(t[0]), left=left, right=Literal(value=None)))
    | _suffix(_IS + _NOT_FLAG + (_kw("true", "false")), _truth_test)
    | _suffix(_IS + _NOT_FLAG + _concat_level,
              lambda left, t: _spelled_call("IS <value>", Cmp(op=_is_op(t[0]), left=left, right=t[1])))
    | _suffix(_NOT_FLAG + pp.Suppress(_kw("in")) + _IN_LIST, lambda left, t: _in_comparison(left, t[0], t[1]))
    | _suffix(_NOT_FLAG + pp.Suppress(_kw("between")) + _concat_level + pp.Suppress(_kw("and")) + _concat_level,
              lambda left, t: _negated(BoolOp(op="and", operands=(
                  Cmp(op=">=", left=left, right=t[1]), Cmp(op="<=", left=left, right=t[2]),
              )), t[0]))
    | _suffix(_NOT_FLAG + _kw("like", "ilike") + _concat_level,
              lambda left, t: _negated(ScalarCall(name=t[1].lower(), args=(left, t[2])), t[0]))
    | _suffix(_sym(r"!~\*|!~|~\*|~", "regex operator") + _concat_level, _regex_operator)
    | (_NOT_FLAG + _kw("similar") + _kw("to")) + _fail(
        "SIMILAR TO is not supported; use LIKE, ILIKE or a regex (x ~ 'p', regexp_like(x, 'p')).")
    | (_kw("regexp", "rlike") + _fail(
        "the REGEXP / RLIKE operators are not supported; use x ~ 'p' or regexp_like(x, 'p')."))
)


def _comparison_node(toks: Sequence[Sequence[Any]]) -> Any:
    left, *suffixes = toks[0]
    if len(suffixes) > 1:
        raise _Problem(
            "chained comparisons are not supported. Each comparison must be a single comparison; split "
            "(e.g.) `1 < x < 10` into `1 < x and x < 10`."
        )
    return suffixes[0].build(left) if suffixes else left


def _not(toks: Sequence[Sequence[Any]]) -> Any:
    return UnaryOp(op="not", operand=toks[0][1])


def _bool(word: str) -> Callable[[Sequence[Sequence[Any]]], Any]:
    return lambda toks: BoolOp(op=word, operands=tuple(toks[0]))


_NOT = _op(_kw("not"))
_BOOL_OP = _op(_kw("and", "or"))
_PREDICATE_LEVELS: Tuple[_Level, ...] = (
    ("nary", {"or"}, _bool("or")),
    ("nary", {"and"}, _bool("and")),
    ("prefix", {"not"}, _not),
    ("operand", _Suffix, lambda node, tail: _comparison_node([[node, *tail]])),
)
_PREDICATE_OPERAND = pp.ZeroOrMore(_NOT) + _concat_level + pp.ZeroOrMore(_CMP_SUFFIX)
_PREDICATE = _sequence(_PREDICATE_OPERAND + pp.ZeroOrMore(_BOOL_OP + _PREDICATE_OPERAND) + ~_BOOL_OP,
                       _PREDICATE_LEVELS)
_TERNARY = _kw("if") + _fail(
    "the Python conditional 'x if cond else y' is not supported; use CASE WHEN cond THEN x ELSE y END or iif(cond, x, y).",
)
expr <<= _PREDICATE + pp.Optional(_TERNARY)
_EXPRESSION = (expr + pp.StringEnd().set_fail_action(_record_failure)).parse_with_tabs()
# A whole-text call with each argument's source offsets.
_LOCATED_ARG = pp.Group(pp.Located(_ANY_ARG))
_LOCATED_CALL = (
    pp.Group(pp.Located(_PATH | _PLACEHOLDER)) + LPAR
    + pp.Group(pp.Optional(_LOCATED_ARG + pp.ZeroOrMore(COMMA + _LOCATED_ARG) + pp.Optional(COMMA))) + RPAR
    + pp.StringEnd()
).parse_with_tabs()


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


class _Reading(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    parsed: Any
    legacy: Tuple[LegacySpan, ...]
    calls: Tuple[CallSpan, ...]
    spellings: Tuple[str, ...] = ()


def parse_expr(text: str) -> ParsedExpr:
    """Parse a Mode-B expression string into a ``ParsedExpr``; a deprecated spelling read is noted for its warning.

    Raises ``ValueError`` (empty / syntax / unsupported form / reserved prefix) or ``UnknownFunctionError``.
    """
    reading = _read(text)
    reserved = next((c for c in reading.calls if not c.quoted and c.name.casefold() in RESERVED_NAMES
                     and c.name.casefold() != AGG_FUNCTION), None)
    if reserved is not None:
        raise ReservedFunctionNameError(name=reserved.callee, where=f"{_unread(text)}")
    if reading.legacy:
        note_legacy_spellings(reading.legacy)
    return reading.parsed


@lru_cache(maxsize=8192)
def reference_spans(text: str) -> Tuple[ParsedExpr, Mapping[int, Tuple[int, int]]]:
    """``text`` parsed, with the offsets of its reference nodes (``Ref``, ``DottedRef``, ``*``) keyed by node id.

    Raises ``ValueError`` when ``text`` does not parse.
    """
    with _PARSE_LOCK:
        _STATE.reset(text)
        _STATE.refs = {}
        try:
            parsed = cast(ParsedExpr, _parse_tree(text))
            found = _STATE.refs
        finally:
            _STATE.refs = None
    return parsed, MappingProxyType(
        {key: (start, start + len(text[start:end].rstrip())) for key, (_node, start, end) in found.items()})


class FilteredSpan(BaseModel):
    """A ``Filtered`` term's offsets in its text: its operand, its condition and the whole term."""

    model_config = ConfigDict(frozen=True)

    operand: Tuple[int, int]
    condition: Tuple[int, int]
    whole: Tuple[int, int]


@lru_cache(maxsize=8192)
def filtered_spans(text: str) -> Tuple[FilteredSpan, ...]:
    """The outermost ``Filtered`` terms of ``text``, in source order.

    Raises ``ValueError`` when ``text`` does not parse.
    """
    with _PARSE_LOCK:
        _STATE.reset(text)
        _STATE.filtered = {}
        try:
            parsed = _parse_tree(text)
            found = _STATE.filtered
        finally:
            _STATE.filtered = None
    spans = [found[id(n)][1] for n in walk_parsed(parsed)
             if isinstance(n, Filtered) and id(n) in found and found[id(n)][0] is n]
    outermost = [s for s in spans if not any(
        o is not s and o.whole[0] <= s.whole[0] and s.whole[1] <= o.whole[1] for o in spans)]
    return tuple(sorted(outermost, key=lambda s: s.whole[0]))


class LiteralComparison(BaseModel):
    """A string literal ``value`` at ``text[start:end]`` compared directly with the reference ``parts`` (per-segment
    ``quoted``)."""

    model_config = ConfigDict(frozen=True)

    value: str
    start: int
    end: int
    parts: Tuple[str, ...]
    quoted: Tuple[bool, ...]


def _reference_reading(node: Any) -> Optional[Tuple[Tuple[str, ...], Tuple[bool, ...]]]:
    if isinstance(node, Ref) and not node.evaluated:
        return (node.name,), (node.quoted,)
    if isinstance(node, DottedRef) and not node.evaluated:
        return node.parts, tuple(node.quoted_at(i) for i in range(len(node.parts)))
    return None


def _compared_literals(node: Cmp) -> Iterator[Tuple[Any, Any]]:
    """``(literal, reference)`` per string literal ``node`` compares directly with a reference."""
    if node.op in _IN_OPS:
        if isinstance(node.right, TupleLit):
            yield from ((e, node.left) for e in node.right.elements)
        return
    yield from ((node.right, node.left), (node.left, node.right))


@lru_cache(maxsize=8192)
def literal_comparisons(text: str) -> Tuple[LiteralComparison, ...]:
    """Each string literal ``text`` compares directly with a column reference — ``=``, ``==``, ``!=``, ``<>``, ``<``,
    ``<=``, ``>``, ``>=`` either way round, or an element of an all-literal ``[NOT] IN`` list — in source order; none
    when ``text`` does not parse."""
    with _PARSE_LOCK:
        _STATE.reset(text)
        _STATE.literals, _STATE.compared = {}, {}
        try:
            parsed = _EXPRESSION.parse_string(_mask_placeholders(text), parse_all=True)[0]
            literals, compared = _STATE.literals, _STATE.compared
        except (ValueError, pp.ParseBaseException):
            return ()
        finally:
            _STATE.literals = _STATE.compared = None
    out: List[LiteralComparison] = []
    written = (n for n in walk_parsed(parsed) if isinstance(n, Cmp) and compared.get(id(n)) is n)
    for cmp in written:
        for literal, other in _compared_literals(cmp):
            reading = _reference_reading(other)
            located = literals.get(id(literal))
            if (reading is not None and located is not None and located[0] is literal and isinstance(literal, Literal)
                    and isinstance(literal.value, str)):
                out.append(LiteralComparison(
                    value=literal.value, start=located[1], end=located[2], parts=reading[0], quoted=reading[1]))
    return tuple(sorted(out, key=lambda c: c.start))


def legacy_spans(text: str) -> Tuple[LegacySpan, ...]:
    """The deprecated spellings in template ``text``, each with its canonical twin; none when it does not parse."""
    try:
        return _read(_bound_strings(text)).legacy
    except Exception:  # noqa: BLE001 — unparseable text has no spans
        return ()


def nonossie_spellings(text: str) -> Tuple[str, ...]:
    """The spellings Ossie Layer 1 does not define that template ``text`` uses and the parser rewrites (``~``, ``->>``,
    ``::``, …); none when it does not parse."""
    try:
        return _read(_bound_strings(text)).spellings
    except Exception:  # noqa: BLE001 — unparseable text has no spellings
        return ()


def call_spans(text: str) -> Tuple[CallSpan, ...]:
    """The single-name calls in template ``text``; none when it does not parse."""
    try:
        return _read(_bound_strings(text)).calls
    except Exception:  # noqa: BLE001 — unparseable text has no spans
        return ()


def unwrap_agg_calls(text: str) -> str:
    """``text`` with each ``AGG(x)`` call (any case) replaced by ``x``, every other byte kept."""
    out: List[str] = []
    last = 0
    for call in call_spans(text):
        if call.name.casefold() != "agg" or call.arguments != 1 or call.start < last:
            continue
        out += [text[last:call.start], text[call.paren + 1:call.end - 1].strip()]
        last = call.end
    return "".join([*out, text[last:]])


#: Parenthesis depth past which an expression is refused: deeper ones exhaust the parser's recursion.
MAX_NESTING = 32


def _nesting(text: str) -> int:
    """The deepest parenthesis nesting in ``text``'s code, literals and comments aside."""
    depth = deepest = 0
    for region in (r for r in _regions(text) if r.kind == "code"):
        for ch in text[region.start:region.end]:
            depth += (ch == "(") - (ch == ")")
            deepest = max(deepest, depth)
    return deepest


def _parse_tree(text: str) -> Any:
    """``text`` parsed by the grammar (the caller holds ``_PARSE_LOCK``); raises ``ValueError`` when it does not parse."""
    if _nesting(text) > MAX_NESTING:
        raise ValueError(f"{_unread(text)}: parentheses nest more than {MAX_NESTING} deep.")
    try:
        masked = _mask_placeholders(text)
        if not masked.strip():
            raise ValueError(f"Empty {_reader('Mode-B')} expression.")
        return _EXPRESSION.parse_string(masked, parse_all=True)[0]
    except _Problem as problem:
        raise ValueError(f"{_unread(text)}: {problem.detail}") from None
    except pp.ParseBaseException as e:
        raise ValueError(f"{_unread(text)}: {_syntax_message(text, e)}") from None
    except RecursionError:
        raise ValueError(f"{_unread(text)}: it nests too deeply to read.") from None


@lru_cache(maxsize=8192)
def _read(text: str) -> _Reading:
    try:
        return _reading(text)
    except RecursionError:
        raise ValueError(f"{_unread(text)}: it nests too deeply to read.") from None


def _reading(text: str) -> _Reading:
    if not text or not text.strip():
        raise ValueError(f"Empty {_reader('Mode-B')} expression.")
    with _PARSE_LOCK:
        _STATE.reset(text)
        parsed = cast(ParsedExpr, _parse_tree(text))
        methods, calls = list(_STATE.methods.values()), sorted(_STATE.calls.values(), key=lambda c: c.start)
        spellings = tuple(_STATE.spellings)
    legacy = tuple(sorted([*_text_legacy_spans(text), *methods], key=lambda s: (s.start, s.end)))
    if any(_is_interval(n) for n in walk_parsed(parsed)):
        parsed = _deferred_intervals(parsed, message=(
            f"{_unread(text)}: interval(n, unit) is only valid as "
            f"`x + interval(n, unit)`, `interval(n, unit) + x` or `x - interval(n, unit)`; "
            f"otherwise use date_add(x, n, unit)."
        ))
    return _Reading(parsed=parsed, legacy=legacy, calls=tuple(calls), spellings=spellings)


_IS_NONE_RE = re.compile(r"\b[Ii][Ss]\s+(?:([Nn][Oo][Tt])\s+)?None\b")
_NONE_RE = re.compile(r"(?<![\w.])None\b(?![.(])")
_IN_LIST_RE = re.compile(r"\b[Ii][Nn]\s*\[")


def _text_legacy_spans(text: str) -> List[LegacySpan]:
    """``==``, ``is [not] None``, bare ``None`` and ``[…]`` after ``IN`` in the code of ``text``."""
    regions = _regions(text)
    out: List[LegacySpan] = []
    for region in (r for r in regions if r.kind == "code"):
        chunk = text[region.start:region.end]
        out += _none_spans(chunk, offset=region.start)
        out += [LegacySpan(kind="==", start=region.start + m.start(), end=region.start + m.end(), written="==", twin="=")
                for m in re.finditer("==", chunk)]
        for m in _IN_LIST_RE.finditer(chunk):
            out += _bracket_list_spans(text, regions=regions, open_at=region.start + m.end() - 1)
    return out


def _none_spans(chunk: str, *, offset: int) -> List[LegacySpan]:
    """``is [not] None`` and bare ``None`` in code ``chunk`` starting at ``offset``."""
    is_none = list(_IS_NONE_RE.finditer(chunk))
    out = [
        LegacySpan(kind="is not None" if m.group(1) else "is None", start=offset + m.start(), end=offset + m.end(),
                   written=m.group(0), twin="IS NOT NULL" if m.group(1) else "IS NULL")
        for m in is_none
    ]
    covered = [(m.start(), m.end()) for m in is_none]
    out += [LegacySpan(kind="bare None", start=offset + m.start(), end=offset + m.end(), written="None", twin="NULL")
            for m in _NONE_RE.finditer(chunk) if not any(a <= m.start() < b for a, b in covered)]
    return out


def _bracket_list_spans(text: str, *, regions: List[_Region], open_at: int) -> List[LegacySpan]:
    """The ``[`` at ``open_at`` and its matching ``]``, each respelled as a parenthesis."""
    depth = 0
    for region in (r for r in regions if r.kind == "code" and r.end > open_at):
        for i in range(max(region.start, open_at), region.end):
            depth += {"[": 1, "]": -1}.get(text[i], 0)
            if depth == 0:
                return [LegacySpan(kind="list after IN", start=open_at, end=open_at + 1, written="[", twin="("),
                        LegacySpan(kind="list after IN", start=i, end=i + 1, written="]", twin=")")]
    return []


def _deferred_intervals(node: Any, *, message: str, memo: Optional[Dict[int, Any]] = None) -> Any:
    """``node`` with each standalone ``interval(…)`` a deferred aggregation candidate; raises ``message`` for one
    that cannot be. ``memo`` rewrites a node shared by ``args`` and ``written_args`` once."""
    memo = {} if memo is None else memo
    if isinstance(node, tuple):
        return tuple(_deferred_intervals(item, message=message, memo=memo) for item in node)
    if not isinstance(node, _BaseNode):
        return node
    if id(node) in memo:
        return memo[id(node)]
    if isinstance(node, ScalarCall) and _is_interval(node):
        deferred = _aggregation_candidate(node.written or "interval", args=node.args, kwargs=(), error=message)
        if deferred is None:
            raise ValueError(message)
        memo[id(node)] = deferred
        return deferred
    update = {f: _deferred_intervals(getattr(node, f), message=message, memo=memo) for f in type(node).model_fields}
    memo[id(node)] = node.model_copy(update=update)
    return memo[id(node)]


def _syntax_message(text: str, error: pp.ParseBaseException) -> str:
    pos = max(_STATE.farthest, error.loc)
    if pos >= len(text.rstrip()):
        return f"unexpected end of expression at column {pos + 1}."
    return f"syntax error at column {pos + 1}, near {text[pos:pos + 12]!r}."


# ---------------------------------------------------------------------------
# Variables
# ---------------------------------------------------------------------------


def placeholder_names(parsed: Any) -> List[str]:
    """Names of every ``Placeholder`` in a parsed tree, in walk order."""
    return [n.name for n in walk_parsed(parsed) if isinstance(n, Placeholder)]


_ANY_BRACE_RE = re.compile(r"\{\{|\}\}|\{([^}]*)\}")
_DIGIT_BRACES_RE = re.compile(r"[0-9, ]*")
_NUMBER_TEXT_RE = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")


def _lookups(text: str, regions: List[_Region]) -> Iterator[Tuple["re.Match[str]", bool]]:
    """Each brace pair binding looks up, with whether it sits in a string literal."""
    for region in regions:
        in_string = region.kind == "string"
        for m in _ANY_BRACE_RE.finditer(text, region.start, region.end):
            if m.group(0) not in ("{{", "}}") and not _literal_braces(m, in_string=in_string):
                yield m, in_string


#: The regions whose ``{name}`` binds (a comment's and a quoted identifier's text is inert).
_BINDING_KINDS = ("code", "string")


def has_bindings(text: str) -> bool:
    """Whether ``bind_variables`` reads ``text``: a variable or a doubled-brace escape."""
    return any(_ANY_BRACE_RE.search(text, r.start, r.end) for r in _regions(text) if r.kind in _BINDING_KINDS)


def _bound_strings(text: str) -> str:
    """``text`` with each string-literal variable read as a same-length run of zeros, as binding parses a template."""
    chars = list(text)
    for m, _ in _lookups(text, [r for r in _regions(text) if r.kind == "string"]):
        if re.fullmatch(_VAR_NAME, m.group(1)):
            chars[m.start():m.end()] = "0" * (m.end() - m.start())
    return "".join(chars)


def binds_in_strings(text: str) -> bool:
    """Whether binding rewrites a string literal of ``text``: a ``{name}`` it substitutes or a ``{{``/``}}`` escape."""
    escaped = any("{{" in text[r.start:r.end] or "}}" in text[r.start:r.end]
                  for r in _regions(text) if r.kind == "string")
    return escaped or _bound_strings(text) != text


_IN_STRING = re.compile(r"\{\{|\}\}|\{(" + _VAR_NAME + r")\}")
_INTERVAL_COUNT = re.compile(r"INTERVAL\s*'\{(" + _VAR_NAME + r")\}'\s*([A-Za-z]+)", re.IGNORECASE)


def _interval_counted(text: str) -> str:
    """``text`` with each interval count ``INTERVAL '{n}' unit`` written in code as ``{n} * INTERVAL '1 unit'``; one
    inside a quoted identifier or a comment stays as written."""
    regions = _regions(text)

    def counted(m: "re.Match[str]") -> str:
        inside = next((r for r in regions if r.start <= m.start() < r.end), None)
        if inside is not None and inside.kind != "code":
            return m.group(0)
        return f"{{{m.group(1)}}} * INTERVAL '1 {m.group(2)}'"

    return _INTERVAL_COUNT.sub(counted, text)


def statement_parameters(text: str) -> str:
    """Native ``text`` as a statement spells it: each ``{name}`` inside a string literal a parameter — the literal
    holding only it as ``{name}``, a longer one a concatenation — and each doubled brace one brace; an interval count
    ``INTERVAL '{n}' unit`` as ``{n} * INTERVAL '1 unit'``."""
    text = _interval_counted(text)
    out, at = [], 0
    for region in (r for r in _regions(text) if r.kind == "string"):
        out.append(text[at:region.start])
        out.append(_string_parameters(text[region.start + 1:region.end - 1].replace("''", "'")))
        at = region.end
    return "".join([*out, text[at:]])


def _string_parameters(value: str) -> str:
    """String literal ``value`` (unquoted) as a statement spells it."""
    pieces: List[str] = []
    chunk, at = [], 0
    for m in _IN_STRING.finditer(value):
        chunk.append(value[at:m.start()])
        at = m.end()
        if m.group(1) is None:
            chunk.append(m.group(0)[0])
            continue
        if "".join(chunk):
            pieces.append(_quoted_text("".join(chunk)))
        chunk = []
        pieces.append(f"{{{m.group(1)}}}")
    rest = "".join([*chunk, value[at:]])
    if rest or not pieces:
        pieces.append(_quoted_text(rest))
    return " || ".join(pieces)


def _quoted_text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def statement_expression(text: str) -> Optional[ParsedExpr]:
    """``text`` read as one expression of a statement; ``None`` when it is not one."""
    try:
        statement = parse_statement("SELECT " + text)
    except SlayerSqlSyntaxError:
        return None
    body = statement.body if isinstance(statement, SqlQuery) else None
    item = body.items[0] if isinstance(body, SqlSelect) and len(body.items) == 1 else None
    return item.expr.tree if item is not None and item.expr is not None else None


def parse_template(text: str) -> ParsedExpr:
    """``parse_expr`` of ``text`` before its string-literal variables are bound: the shape binding parses."""
    return parse_expr(_bound_strings(text))


def variable_names(text: str) -> List[str]:
    """The variables binding ``text`` looks up, in text order."""
    names: Dict[str, None] = {}
    for m, _ in _lookups(text, [r for r in _regions(text) if r.kind in _BINDING_KINDS]):
        if re.fullmatch(_VAR_NAME, m.group(1)):
            names[m.group(1)] = None
    return list(names)


def string_variable_names(text: str) -> List[str]:
    """The variables binding ``text`` looks up inside a string literal, in text order."""
    names: Dict[str, None] = {}
    for m, in_string in _lookups(text, [r for r in _regions(text) if r.kind == "string"]):
        if in_string and re.fullmatch(_VAR_NAME, m.group(1)):
            names[m.group(1)] = None
    return list(names)


def bare_variable_names(text: str) -> List[str]:
    """The variables binding ``text`` looks up outside a string literal, in text order."""
    names: Dict[str, None] = {}
    for m, in_string in _lookups(text, [r for r in _regions(text) if r.kind in _BINDING_KINDS]):
        if not in_string and re.fullmatch(_VAR_NAME, m.group(1)):
            names[m.group(1)] = None
    return list(names)


def text_variable_names(texts: Sequence[str]) -> List[str]:
    """The variables ``texts`` look up only inside string literals that their statement spelling
    (``statement_parameters``) keeps as text: an interval count is a number."""
    counted = [_interval_counted(t) for t in texts]
    bare = {n for t in counted for n in bare_variable_names(t)}
    return list(dict.fromkeys(n for t in counted for n in string_variable_names(t) if n not in bare))


def look_alike_names(value: str) -> List[str]:
    """The variables a string literal of value ``value`` spells as ``{name}``, in text order."""
    return variable_names("'" + value.replace("'", "''") + "'")


def bind_variables(text: str, variables: Mapping[str, Any], *, statement: bool = False) -> str:
    """``text`` with every ``{name}`` bound as a literal value: inside a string literal its text,
    in a bare literal slot a number or boolean, as a whole ``IN`` list a list; under ``statement`` (a SLayer SQL
    statement's query) a bare slot takes a literal of the value's type, a string as a string. The template is
    parsed first, so no value can change the expression's structure."""
    if not _ANY_BRACE_RE.search(text):
        return text
    try:
        regions = [r for r in _regions(text) if r.kind in _BINDING_KINDS]
    except _Problem as problem:
        raise ValueError(f"{_unread(text)}: {problem.detail}") from None
    for region in regions:
        chunk = text[region.start:region.end]
        if region.kind == "code" and ("{?" in chunk or "?}" in chunk):
            raise ValueError(f"{_optional_blocks()} Got: {text!r}.")
    for m, in_string in _lookups(text, regions):
        _check_variable(m, text=text, variables=variables, in_string=in_string)
    # Strings bound and ``{{`` / ``}}`` outside strings read as braces: the grammar judges the variable slots.
    template = parse_expr(_spliced(text, variables=variables, regions=regions, kinds=("string",), code_braces=True))
    if statement:
        _refuse_reference_slots(template)
    text_slots = _text_slot_ordinals(template, variables=variables)
    return _spliced(
        text, variables=variables, regions=regions, kinds=("string", "code"), code_braces=False, text_slots=text_slots,
        in_slots=_in_slot_ordinals(template), statement=statement,
    )


def _refuse_reference_slots(template: Any) -> None:
    """A statement's placeholder standing for a reference (``partition_by={x}``) is refused: it names nothing."""
    for node in walk_parsed(template):
        named = [(node.name, node.value)] if isinstance(node, NamedArg) else []
        if isinstance(node, (AggCall, TransformCall)):
            named += list(node.kwargs)
        for name, value in named:
            found = next((v for v in walk_parsed(value) if isinstance(v, Placeholder)), None)
            if _binds_references(name) and found is not None:
                raise VariableError(f"{_LITERAL_VALUES}; variable '{found.name}' cannot name the {name} reference: "
                                    f"write the field itself.")


def _in_slot_ordinals(template: Any) -> frozenset[int]:
    """Textual ordinals of the placeholders forming a whole ``IN`` right-hand side: left for ``parse_bound_expr``."""
    starts = sorted({n.start for n in walk_parsed(template) if isinstance(n, Placeholder)})
    return frozenset(
        starts.index(node.right.start)
        for node in walk_parsed(template)
        if isinstance(node, Cmp) and node.op in _IN_OPS and isinstance(node.right, Placeholder)
    )


def parse_bound_expr(text: str, variables: Mapping[str, Any]) -> ParsedExpr:
    """``parse_expr`` of ``text``, each placeholder ``bind_variables`` left as a whole ``IN`` right-hand side bound to
    its value in ``variables``."""
    return _with_in_variables(parse_expr(text), variables=variables)


def _with_in_variables(node: Any, *, variables: Mapping[str, Any]) -> Any:
    if isinstance(node, tuple):
        mapped = tuple(_with_in_variables(n, variables=variables) for n in node)
        return node if all(a is b for a, b in zip(mapped, node)) else mapped
    if not isinstance(node, _BaseNode):
        return node
    if (isinstance(node, Cmp) and node.op in _IN_OPS and isinstance(node.right, Placeholder)
            and node.right.name in variables):
        value = variables[node.right.name]
        listed = isinstance(value, (list, tuple))
        bound = BoundVariable(name=node.right.name, values=tuple(value) if listed else (value,), listed=listed)
        return node.model_copy(update={"left": _with_in_variables(node.left, variables=variables), "right": bound})
    update = {f: _with_in_variables(getattr(node, f), variables=variables) for f in type(node).model_fields}
    changed = {f: v for f, v in update.items() if v is not getattr(node, f)}
    return node.model_copy(update=changed) if changed else node


def _text_slot_ordinals(template: Any, *, variables: Mapping[str, Any]) -> frozenset[int]:
    """Textual ordinals of the placeholders filling a pattern / path / replacement slot, checked here so an
    error names the variable."""
    starts = sorted({n.start for n in walk_parsed(template) if isinstance(n, Placeholder)})
    return frozenset(
        starts.index(placeholder.start)
        for node in walk_parsed(template)
        if isinstance(node, ScalarCall) and node.name in STRING_SLOTS
        for placeholder in _checked_slot_placeholders(node, variables=variables)
    )


def _checked_slot_placeholders(call: ScalarCall, *, variables: Mapping[str, Any]) -> List[Placeholder]:
    """``call``'s text-slot placeholders, each value checked against its slot."""
    found: List[Placeholder] = []
    pattern: Optional[RegexPattern] = None
    for pos in STRING_SLOTS[call.name]:
        arg = call.args[pos] if pos < len(call.args) else None
        value = _slot_text(call, pos=pos, arg=arg, variables=variables)
        if value is None:
            continue
        variable = arg.name if isinstance(arg, Placeholder) else None
        pattern = _check_slot(call.name, pos=pos, value=value, variable=variable, pattern=pattern)
        if isinstance(arg, Placeholder):
            found.append(arg)
    return found


def _slot_text(call: ScalarCall, *, pos: int, arg: Any, variables: Mapping[str, Any]) -> Optional[str]:
    """The text filling a slot: a variable's value (which must be text) or a string literal's."""
    if not isinstance(arg, Placeholder):
        value = getattr(arg, "value", None)
        return value if isinstance(value, str) else None
    value = variables.get(arg.name)
    if not isinstance(value, str):
        raise VariableError(
            f"Variable '{arg.name}' fills the {slot_name(call.name, pos)} of {call.name}() and must hold text; "
            f"got {type(value).__name__}."
        )
    return value


def _check_slot(
    fn: str, *, pos: int, value: str, variable: Optional[str], pattern: Optional[RegexPattern],
) -> Optional[RegexPattern]:
    """Checks one slot's text; returns the call's pattern so far."""
    if fn == "json_value":
        if variable:
            check_path(fn, value, variable=variable)
        return pattern
    if pos == 1:
        return check_pattern(fn, value, variable=variable)
    if variable and pattern is not None:
        check_replacement(fn, value, pattern=pattern, variable=variable)
    return pattern


def _spliced(
    text: str, *, variables: Mapping[str, Any], regions: List[_Region], kinds: Tuple[str, ...], code_braces: bool,
    text_slots: frozenset[int] = frozenset(), in_slots: frozenset[int] = frozenset(), statement: bool = False,
) -> str:
    out: List[str] = []
    cursor = 0
    ordinal = count()
    for region in regions:
        out.append(text[cursor:region.start])
        chunk = text[region.start:region.end]
        if region.kind in kinds:
            in_string = region.kind == "string"
            chunk = _ANY_BRACE_RE.sub(
                partial(
                    _bound_text, text=text, region_start=region.start, in_string=in_string, variables=variables,
                    text_slots=text_slots, in_slots=in_slots, ordinal=ordinal, statement=statement,
                ),
                chunk,
            )
        elif code_braces:
            chunk = chunk.replace("{{", "{").replace("}}", "}")
        out.append(chunk)
        cursor = region.end
    out.append(text[cursor:])
    return "".join(out)


def _literal_braces(match: "re.Match[str]", *, in_string: bool) -> bool:
    """A string-literal brace pair holding only digits, commas and spaces (``{3}``, ``{1, 2}``) is text."""
    return in_string and match.group(1) is not None and _DIGIT_BRACES_RE.fullmatch(match.group(1)) is not None


def _check_variable(match: "re.Match[str]", *, text: str, variables: Mapping[str, Any], in_string: bool) -> None:
    name = match.group(1)
    if not re.fullmatch(_VAR_NAME, name):
        raise VariableError(
            f"Invalid variable name '{name}' in filter: {text!r}. "
            f"Variable names must contain only letters, digits, and underscores."
        )
    if name not in variables:
        hint = " For literal braces in a string (e.g. a regex), write {{ and }}." if in_string else ""
        raise VariableError(
            f"Undefined variable '{name}' in filter: {text!r}. Available variables: {sorted(variables)}.{hint}",
            variable=name,
        )


def _bound_text(
    match: "re.Match[str]", *, text: str, region_start: int, in_string: bool, variables: Mapping[str, Any],
    text_slots: frozenset[int], ordinal: Iterator[int], in_slots: frozenset[int] = frozenset(), statement: bool = False,
) -> str:
    bound = _bound_value_text(
        match, in_string=in_string, variables=variables, text_slots=text_slots, ordinal=ordinal, in_slots=in_slots,
        statement=statement,
    )
    start = region_start + match.start()
    # A negative value right after a ``-`` would make a ``--`` comment.
    touches_minus = not in_string and start > 0 and text[start - 1] == "-" and bound.startswith("-")
    return " " + bound if touches_minus else bound


def _bound_value_text(
    match: "re.Match[str]", *, in_string: bool, variables: Mapping[str, Any], text_slots: frozenset[int],
    ordinal: Iterator[int], in_slots: frozenset[int], statement: bool = False,
) -> str:
    whole = match.group(0)
    if whole in ("{{", "}}"):
        return whole[0]
    if _literal_braces(match, in_string=in_string):
        return whole
    name = match.group(1)
    value = variables[name]
    if in_string:
        return value_text(name, value).replace("'", "''")
    position = next(ordinal)
    if position in in_slots:
        return whole
    if position in text_slots:
        return _literal_text(name, value)
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_literal_text(name, v) for v in value) + "]"
    return _literal_text(name, value) if statement else bare_literal_text(name, value)


def value_text(name: str, value: Any) -> str:
    """A scalar variable value's text inside a string literal."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        return _number_text(name, value)
    raise ValueError(f"Variable '{name}' must be a string, number, boolean, or list/tuple, got {type(value).__name__}")


def _number_text(name: str, value: int | float) -> str:
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"Variable '{name}' must be finite, got {value!r}")
    return str(value)


def _literal_text(name: str, value: Any) -> str:
    """One value as a literal: a string quoted, a number or boolean as itself."""
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, (list, tuple)):
        raise ValueError(f"{_LITERAL_VALUES}: variable '{name}' holds a nested list; a list's elements are scalars.")
    return value_text(name, value)


def bare_literal_text(name: str, value: Any) -> str:
    """A variable value spelled for a bare literal slot: a number or boolean, a numeric string as its number."""
    if isinstance(value, str):
        stripped = value.strip()
        if _NUMBER_TEXT_RE.fullmatch(stripped):
            return stripped
        raise ValueError(
            f"{_LITERAL_VALUES}: variable '{name}' holds the text {value!r} in a number or boolean slot; "
            f"put the placeholder inside quotes ('{{{name}}}') to use it as a string."
        )
    return value_text(name, value)


# ---------------------------------------------------------------------------
# Saved-metric dependencies
# ---------------------------------------------------------------------------


class _MetricScope(BaseModel):
    """What a saved metric's names resolve against."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    names: frozenset[str]
    aggregations: frozenset[str]
    fields: Optional[frozenset[str]] = None
    relationship_path: Optional[Callable[[Tuple[str, ...]], bool]] = None


def metric_dependency_problems(
    expressions: List[Tuple[Optional[str], str]], *, aggregations: frozenset[str] = frozenset(),
    fields: Optional[frozenset[str]] = None, relationship_path: Optional[Callable[[Tuple[str, ...]], bool]] = None,
) -> List[Optional[str]]:
    """Per ``(name, expression)``: why the saved metric cannot resolve among its peers, else ``None``.

    Outside an aggregation a bare name must be a peer metric; an aggregation must be built-in
    or one of ``aggregations``, and, given ``fields``, read only those fields or paths
    ``relationship_path`` accepts; a metric on a cycle, or reading one that cannot resolve, cannot
    resolve either."""
    scope = _MetricScope(names=frozenset(name for name, _ in expressions if name), aggregations=aggregations,
                          fields=fields, relationship_path=relationship_path)
    own: Dict[int, Optional[str]] = {}
    deps: Dict[int, set] = {}
    for i, (_name, expression) in enumerate(expressions):
        try:
            refs, problem = _metric_refs(parse_expr(expression), scope=scope)
        except ValueError as e:
            refs, problem = set(), str(e)
        own[i], deps[i] = problem, refs
    index = {name: i for i, (name, _) in enumerate(expressions) if name}
    out: List[Optional[str]] = []
    for i, (name, _) in enumerate(expressions):
        out.append(_resolution_problem(i, own=own, deps=deps, index=index, path=(name or "",)))
    return out


def _resolution_problem(
    i: int, *, own: Dict[int, Optional[str]], deps: Dict[int, set], index: Dict[str, int], path: Tuple[str, ...],
) -> Optional[str]:
    if own[i] is not None:
        return own[i]
    for dep in sorted(deps[i]):
        if dep in path:
            return f"saved metric {dep!r} has a cyclic reference: {' → '.join((*path, dep))}"
        problem = _resolution_problem(index[dep], own=own, deps=deps, index=index, path=(*path, dep))
        if problem is not None:
            return problem if dep == path[-1] else f"{dep!r} cannot resolve: {problem}"
    return None


def _metric_refs(node: Any, *, scope: _MetricScope) -> Tuple[set, Optional[str]]:
    """The peer metrics ``node`` reads outside aggregations, and the first problem found."""
    declared = {a.casefold() for a in scope.aggregations}
    if isinstance(node, (ScalarCall, Cast)):
        reading = aggregation_reading(node)
        if reading is not None and reading.agg.casefold() in declared:
            return _metric_refs(reading, scope=scope)
    if isinstance(node, (Ref, DottedRef, AggCall)):
        return _leaf_metric_refs(node, scope=scope, declared=declared)
    if isinstance(node, Filtered):
        refs, problem = _metric_refs(node.operand, scope=scope)
        return refs, problem or _inputs_problem([node.condition], reader="FILTER", scope=scope)
    keys = [i.source if is_sort_item(i) else i for i in order_by_items(node)] if isinstance(node, TransformCall) else []
    if keys:
        return _sort_key_refs(keys, scope=scope, declared=declared)
    refs: set = set()
    for child in _metric_children(node):
        found, problem = _metric_refs(child, scope=scope)
        if problem is not None:
            return refs, problem
        refs |= found
    return refs, None


def _leaf_metric_refs(node: Ref | DottedRef | AggCall, *, scope: _MetricScope,
                      declared: set[str]) -> Tuple[set, Optional[str]]:
    """The peer metric a name reads, or the problem with a name or an aggregation in a saved metric."""
    if isinstance(node, Ref):
        return ({node.name}, None) if node.name in scope.names else (set(), _not_a_metric(node.name, scope=scope))
    if isinstance(node, DottedRef):
        dotted = ".".join(node.parts)
        return set(), f"Cross-dataset metric '{dotted}' must include an aggregation (e.g., 'sum({dotted})')."
    known = normalize_aggregation_name(node.agg) in BUILTIN_AGGREGATIONS or node.agg.casefold() in declared
    return set(), _aggregation_input_problem(node, scope=scope) if known else f"unknown aggregation {node.agg!r}"


def _not_a_metric(name: str, *, scope: _MetricScope) -> str:
    guess = did_you_mean(name=name, candidates=sorted(scope.names))
    hint = f" {guess}" if guess else ""
    return (
        f"'{name}' is not a saved metric.{hint} Reference a saved metric by its bare name, or "
        f"aggregate a field (e.g., 'sum({name})'). For COUNT(*), use 'count(*)'."
    )


def _sort_key_refs(keys: List[Any], *, scope: _MetricScope, declared: set[str]) -> Tuple[set, Optional[str]]:
    """A rank's sort keys' peer metrics and first problem: the first key judged like a positional input."""
    refs, problem = _metric_refs(keys[0], scope=scope)
    for key in keys[1:]:
        if problem is not None:
            break
        found, problem = _tie_break_refs(key, scope=scope, declared=declared)
        refs |= found
    return refs, problem


def _tie_break_refs(node: Any, *, scope: _MetricScope, declared: set[str]) -> Tuple[set, Optional[str]]:
    """A later rank sort key's peer metrics and first problem: any other name it reads is a field read."""
    refs: set = set()
    for leaf in walk_parsed_refs(node):
        if isinstance(leaf, Ref) and leaf.name in scope.names:
            refs.add(leaf.name)
            continue
        found, problem = (_leaf_metric_refs(leaf, scope=scope, declared=declared) if isinstance(leaf, AggCall)
                          else (set(), _inputs_problem([leaf], reader="sort key", scope=scope)))
        if problem is not None:
            return refs, problem
        refs |= found
    return refs, None


def _metric_children(node: Any) -> List[Any]:
    if isinstance(node, TransformCall):
        return [node.input]
    if isinstance(node, WindowCall):
        return [node.function]
    return list(_operands(node))


def _aggregation_input_problem(node: AggCall, *, scope: _MetricScope) -> Optional[str]:
    """The first name an aggregation reads that is neither a field nor a relationship path; unchecked without fields."""
    inputs = [node.source, node.filter, *node.args, *(v for _, v in node.kwargs), *(i.value for i in node.order)]
    return _inputs_problem(inputs, reader=f"aggregation {node.agg!r}", scope=scope)


def _inputs_problem(inputs: List[Any], *, reader: str, scope: _MetricScope) -> Optional[str]:
    """The first name ``inputs`` read, nested aggregations' included, that is neither a field nor a relationship path;
    unchecked without fields."""
    if scope.fields is None:
        return None
    for leaf in (ref for value in inputs if value is not None for ref in walk_parsed_refs(value)):
        if isinstance(leaf, AggCall):
            problem = _aggregation_input_problem(leaf, scope=scope)
            if problem is not None:
                return problem
        elif isinstance(leaf, Ref) and leaf.name not in scope.fields:
            return f"{reader} reads {leaf.name!r}, which is not a field of the dataset"
        elif isinstance(leaf, DottedRef) and not (
                scope.relationship_path is not None and scope.relationship_path(tuple(leaf.parts))):
            return f"{reader} reads {'.'.join(leaf.parts)!r}, which no relationship path reaches"
    return None


# ---------------------------------------------------------------------------
# Reference walk
# ---------------------------------------------------------------------------


def walk_parsed_refs(
    parsed: ParsedExpr, *, conditions: bool = True,
) -> Iterator[Ref | DottedRef | AggCall]:
    """Yield the reference-bearing leaves (``Ref`` / ``DottedRef`` / ``AggCall``)
    of a tree — scope-free name extraction for schema-drift / memory tagging.

    ``AggCall`` is yielded whole (args/kwargs/filter opaque); ``TransformCall``
    descends its value (a rank's ``order_by=`` sort keys) only; a ``Filtered`` term's condition only under ``conditions``;
    every other composite descends its operands. A shared node is visited once.
    """
    yield from _walk_parsed_refs(parsed, conditions=conditions, seen=set())


def _walk_parsed_refs(parsed: Any, *, conditions: bool, seen: set) -> Iterator[Ref | DottedRef | AggCall]:
    if id(parsed) in seen:
        return
    seen.add(id(parsed))
    if isinstance(parsed, (Ref, DottedRef, AggCall)):
        yield parsed
        return
    if isinstance(parsed, TransformCall):
        children: List[Any] = [i.source if is_sort_item(i) else i for i in order_by_items(parsed)] or [parsed.input]
    elif isinstance(parsed, Filtered):
        children = [parsed.operand, parsed.condition] if conditions else [parsed.operand]
    elif isinstance(parsed, WindowCall):
        children = [parsed.function, *parsed.partition, *(item.value for item in parsed.order)]
    else:
        children = _operands(parsed)
    for child in children:
        yield from _walk_parsed_refs(child, conditions=conditions, seen=seen)


# ---------------------------------------------------------------------------
# Call dispatch
# ---------------------------------------------------------------------------


# The node kinds an ``AggCall.source`` may take: a field, star, or an aggregation-free
# scalar expression, predicates included (a bare TupleLit is not a value).
_AGG_SOURCE_KINDS = (
    Ref, DottedRef, StarSource, Literal, TemporalLiteral, Placeholder, Positional, ScalarCall, DateTrunc, NamedArg, Cast,
    Arith, UnaryOp, Cmp, BoolOp, WindowCall, AsOf,
)


def _contains_agg_or_transform(node: Any) -> bool:
    """Whether a parsed subtree contains any AggCall / TransformCall."""
    if isinstance(node, (AggCall, TransformCall, Filtered)):
        return True
    return any(_contains_agg_or_transform(c) for c in _operands(node))


def _operands(node: Any) -> List[Any]:
    """The value operands of a row-level composite (empty for leaves and calls with their own scope)."""
    if isinstance(node, ScalarCall):
        return list(node.args)
    if isinstance(node, (DateTrunc, NamedArg)):
        return [node.value]
    if isinstance(node, Cast):
        return [node.source]
    if isinstance(node, (Arith, Cmp)):
        return [node.left, node.right]
    if isinstance(node, UnaryOp):
        return [node.operand]
    if isinstance(node, BoolOp):
        return list(node.operands)
    return []


def _source_leaves(node: Any):
    """Composition leaves of an agg source, treating an inner AggCall /
    TransformCall as opaque."""
    children = _operands(node)
    if not children:
        yield node
        return
    for child in children:
        yield from _source_leaves(child)


def _validated_agg_source(source: Any, *, func_name: str, original: str) -> Any:
    """Validate a functional aggregation's first argument as its source; an attached
    (re-aggregation) or mixed source is accepted."""
    leaves = list(_source_leaves(source))
    if any(isinstance(leaf, (AggCall, AggOf, TransformCall, Filtered)) for leaf in leaves):
        return source
    if not isinstance(source, _AGG_SOURCE_KINDS):
        raise ValueError(
            f"{_unread(original)}: {func_name!r} cannot "
            f"aggregate a {type(source).__name__}; the aggregated expression "
            f"must be built from fields, literals, arithmetic, comparisons, "
            f"and scalar functions."
        )
    return source


def _reject_bare_star_args(
    args: Tuple[Any, ...],
    kwargs: Tuple[Tuple[str, Any], ...],
    *,
    func_name: str,
    original: str,
) -> None:
    """``*`` is only an aggregation source — reject it as a plain call arg."""
    values = list(args) + [v for _, v in kwargs]
    if any(isinstance(v, StarSource) for v in values):
        raise ValueError(
            f"{_unread(original)}: '*' is only valid as "
            f"an aggregation source (e.g. count(*)), not as an argument to "
            f"{func_name!r}."
        )


def _reference_onto_path(node: Ref | DottedRef | StarSource, *, path: Tuple[str, ...]) -> DottedRef:
    unquoted = (False,) * len(path)
    if isinstance(node, StarSource):
        return DottedRef(parts=(*path, "*"))
    own = dotted_quoting(node)
    parts = (node.name,) if isinstance(node, Ref) else node.parts
    return DottedRef(parts=(*path, *parts), quoted=node.quoted, quoted_parts=(*unquoted, *own), evaluated=node.evaluated)


class _OntoPath:
    """Rewrites every reference position (``walk_references``'s) under a relationship path; a shared node once."""

    def __init__(self, path: Tuple[str, ...]) -> None:
        self.path = path
        self.memo: Dict[int, Any] = {}

    def node(self, node: Any) -> Any:
        if isinstance(node, tuple):
            return tuple(self.node(item) for item in node)
        if not isinstance(node, _BaseNode):
            return node
        if id(node) not in self.memo:
            self.memo[id(node)] = self._rewritten(node)
        return self.memo[id(node)]

    def _rewritten(self, node: Any) -> Any:
        if isinstance(node, (Ref, DottedRef, StarSource)):
            return _reference_onto_path(node, path=self.path)
        if isinstance(node, NamedArg):
            return node if _is_word_argument(node.name) else node.model_copy(update={"value": self.node(node.value)})
        if isinstance(node, TransformCall):
            return node.model_copy(update={
                "input": self.node(node.input),
                "args": tuple(self.node(a) if isinstance(a, NamedArg) and _binds_references(a.name)
                              else a for a in node.args),
                "kwargs": self._keywords(node.kwargs, keep=lambda name: not _binds_references(name)),
            })
        if isinstance(node, AggCall):
            return node.model_copy(update={
                "source": self.node(node.source), "args": self.node(node.args), "filter": self.node(node.filter),
                "kwargs": self._keywords(node.kwargs, keep=_is_word_argument), "order": self.node(node.order),
            })
        return node.model_copy(update={f: self.node(getattr(node, f)) for f in type(node).model_fields})

    def _keywords(self, kwargs: Tuple[Tuple[str, Any], ...], *, keep: Callable[[str], bool]) -> Tuple[Tuple[str, Any], ...]:
        return tuple((name, value if keep(name) else self.node(value)) for name, value in kwargs)


#: A transform argument that binds references; its others are scalars.
_TRANSFORM_REFERENCE_ARGUMENTS = frozenset({"partition_by", "order_by"})
#: A keyword whose value is a word, never a reference.
_WORD_ARGUMENTS = frozenset({"direction"})


def _binds_references(name: str) -> bool:
    return name.lower() in _TRANSFORM_REFERENCE_ARGUMENTS


def _is_word_argument(name: str) -> bool:
    return name.lower() in _WORD_ARGUMENTS


def _reference_children(node: Any) -> Iterator[Tuple[Any, Optional[str]]]:
    """``(child, aggregation)`` of the reference-bearing children of ``node``; ``aggregation`` names a ``*``'s call."""
    if isinstance(node, (tuple, list)):
        yield from ((item, None) for item in node)
    elif isinstance(node, TransformCall):
        yield from _transform_children(node)
    elif isinstance(node, NamedArg):
        if not _is_word_argument(node.name):
            yield node.value, None
    elif isinstance(node, AggCall):
        yield from _aggregation_children(node)
    elif isinstance(node, _BaseNode):
        yield from ((getattr(node, f), None) for f in type(node).model_fields if f != "written_args")


def _transform_children(node: TransformCall) -> Iterator[Tuple[Any, Optional[str]]]:
    yield node.input, None
    named = [a.value for a in node.args if isinstance(a, NamedArg) and _binds_references(a.name)]
    keywords = [value for name, value in node.kwargs if _binds_references(name)]
    yield from ((value, None) for value in (*named, *keywords))


def _aggregation_children(node: AggCall) -> Iterator[Tuple[Any, Optional[str]]]:
    yield node.source, node.agg
    yield node.args, None
    yield from ((value, None) for name, value in node.kwargs if not _is_word_argument(name))
    yield node.filter, None
    yield node.order, None


def map_partition_keys(node: Any, *, spell: Callable[[Any], Any]) -> Any:
    """``node`` with every ``partition_by=`` value replaced by ``spell(value)``."""
    if isinstance(node, tuple):
        return tuple(map_partition_keys(n, spell=spell) for n in node)
    if not isinstance(node, BaseModel):
        return node
    if isinstance(node, NamedArg) and node.name.lower() == "partition_by":
        return node.model_copy(update={"value": spell(map_partition_keys(node.value, spell=spell))})
    update = {f: map_partition_keys(getattr(node, f), spell=spell) for f in type(node).model_fields}
    if isinstance(node, (AggCall, TransformCall)):
        update["kwargs"] = tuple((k, spell(v) if k.lower() == "partition_by" else v) for k, v in update["kwargs"])
    return node.model_copy(update=update)


def walk_references(node: Any, aggregation: Optional[str] = None) -> Iterator[Tuple[Any, Optional[str]]]:
    """``(reference, aggregation)`` of every reference (``Ref``, ``DottedRef``, ``*``) in a reference position of
    ``node``; ``aggregation`` names a ``*``'s aggregation."""
    if isinstance(node, (Ref, DottedRef, StarSource)):
        yield node, aggregation
        return
    for child, agg in _reference_children(node):
        yield from walk_references(child, agg)


def map_refs(node: Any, fn: Callable[[Ref | DottedRef], Any]) -> Any:
    """``node`` with each reference replaced by ``fn(ref)``; ``fn`` returns the reference itself to keep it."""
    if isinstance(node, (Ref, DottedRef)):
        return fn(node)
    if isinstance(node, (tuple, list)):
        mapped = [map_refs(n, fn) for n in node]
        return node if all(a is b for a, b in zip(mapped, node)) else type(node)(mapped)
    if not isinstance(node, _BaseNode):
        return node
    update = {f: map_refs(getattr(node, f), fn) for f in type(node).model_fields}
    changed = {f: v for f, v in update.items() if v is not getattr(node, f)}
    return node.model_copy(update=changed) if changed else node


def onto_path(node: Any, path: Sequence[str]) -> Any:
    """``node`` with every reference and ``*``, at any depth, read under the relationship ``path``."""
    return _OntoPath(tuple(path)).node(node) if path else node


def _is_literal_arg(node: Any) -> bool:
    if isinstance(node, UnaryOp) and node.op == "-":
        return isinstance(node.operand, Literal)
    return isinstance(node, (Literal, Placeholder, Positional))


def _method_call_refusal(name: str, *, args: Tuple[Any, ...], kwargs: Tuple[Tuple[str, Any], ...]) -> Optional[str]:
    """Why ``<path>.<name>(args)`` has no single functional reading, else ``None``."""
    lowered = name.lower()
    transform_only = lowered in ALL_TRANSFORMS and normalize_aggregation_name(name) not in BUILTIN_AGGREGATIONS
    if lowered in SCALAR_FUNCTIONS or lowered in DATE_PART_ALIASES or transform_only:
        return f"calls {name!r}, which is not an aggregation"
    if not args:
        return "needs the aggregated value as its first argument"
    if any(isinstance(leaf, (DottedRef, AggCall, TransformCall)) for leaf in _source_leaves(args[0])):
        return "may read only bare field names of that path"
    named = [(a.name, a.value) for a in args[1:] if isinstance(a, NamedArg)] + list(kwargs)
    if any(k.lower() == "partition_by" for k, _ in named):
        return "cannot take partition_by="
    further = [a.value if isinstance(a, NamedArg) else a for a in args[1:]]
    if not all(_is_literal_arg(v) for v in (*further, *(v for _, v in kwargs))):
        return "takes only literal further arguments"
    return None


def _method_call(
    *, path: Tuple[str, ...], name: str, args: Tuple[Any, ...], kwargs: Tuple[Tuple[str, Any], ...],
    span: Tuple[int, int],
) -> ParsedExpr:
    """``<path>.<agg>(<source>, <literals>)`` as its functional twin ``<agg>(<path>.<source>, …)``, a deprecated
    spelling; a library name is a deferred aggregation candidate."""
    original = _STATE.text
    if name.lower() in RESERVED_SCALAR_NAMES:
        args, kwargs = _keyword_args(args, kwargs)
    twin_args: Tuple[Any, ...] = (onto_path(args[0], path), *args[1:]) if args else ()
    reason = _method_call_refusal(name, args=args, kwargs=kwargs)
    message = (
        f"{_unread(original)}: the method call {'.'.join(path)}.{name}(...) "
        f"{reason}; write the functional form, e.g. {name}{_canonical_call_params(twin_args, kwargs)}."
    )
    deferred = reason is not None and twin_args and name.lower() in RESERVED_SCALAR_NAMES and (
        _method_call_refusal("_", args=args, kwargs=kwargs) is None
    )
    if reason is not None and not deferred:
        raise ValueError(message)
    start, end = span
    _STATE.methods[span] = LegacySpan(
        kind="method-call", start=start, end=end, written=original[start:end],
        twin=f"{name}{_canonical_call_params(twin_args, kwargs) or '()'}",
    )
    if deferred:
        source, *rest = twin_args
        return AggCall(source=source, agg=name, args=tuple(rest), kwargs=kwargs, library_error=message)
    return _dispatch_call(name, args=twin_args, kwargs=kwargs, original=original)


def _keyword_args(
    args: Tuple[Any, ...], kwargs: Tuple[Tuple[str, Any], ...],
) -> Tuple[Tuple[Any, ...], Tuple[Tuple[str, Any], ...]]:
    """A scalar-parsed call's ``name = value`` arguments after the first as ``NamedArg``s, classified at binding."""
    out = [args[0]] if args else []
    for arg in args[1:]:
        name = keyword_spelling(arg)
        out.append(arg if name is None else NamedArg(name=name, value=arg.right))
    return tuple(out), kwargs


def aggregation_reading(call: ScalarCall | Cast) -> Optional[AggCall]:
    """The aggregation call ``call`` reads as when its owning dataset defines ``call.written``; ``None`` when it has no
    field-bearing value argument."""
    if call.written is None:
        return None
    if call.written_args is not None:
        args = call.written_args
    elif isinstance(call, ScalarCall):
        args = call.args
    else:
        return None
    return _aggregation_candidate(call.written, args=args, kwargs=(), error=None)


def _aggregation_candidate(
    func_name: str, *, args: Tuple[Any, ...], kwargs: Tuple[Tuple[str, Any], ...], error: Optional[str],
) -> Optional[AggCall]:
    """``func_name(args)`` as an aggregation call over a field-bearing value, else ``None``."""
    args, kwargs = _keyword_args(args, kwargs)
    if not args or not isinstance(args[0], _AGG_SOURCE_KINDS) or _contains_agg_or_transform(args[0]):
        return None
    if not any(isinstance(leaf, (Ref, DottedRef)) for leaf in _source_leaves(args[0])):
        return None
    return AggCall(source=args[0], agg=func_name, args=args[1:], kwargs=kwargs, library_error=error)


_SCALAR_MIN_MAX = {"min": "least", "max": "greatest"}


def partition_member(node: Any) -> Any:
    """A partition key as written: ``plus`` / ``except`` its relative node, ``fill(k, V)`` its filled member."""
    if isinstance(node, AggCall) and not (node.kwargs or node.filter is not None or node.distinct or node.order):
        name = node.agg.lower()
        if name in RELATIVE_OPS:
            return RelativeGrain(op=name, keys=tuple(partition_member(k) for k in (node.source, *node.args)))
        if name == FILL_CALL and len(node.args) <= 1 and not any(isinstance(a, NamedArg) for a in node.args):
            return FillKey(key=node.source, values=node.args[0] if node.args else None)
    return node


def _partition_value(value: Any) -> Any:
    return tuple(partition_member(v) for v in value) if isinstance(value, tuple) else partition_member(value)


def _with_partition_values(node: Any) -> Any:
    """A call with its ``partition_by=`` value read as partition keys."""
    if not isinstance(node, (AggCall, TransformCall)):
        return node
    if isinstance(node, TransformCall) and isinstance(node.input, NamedArg) and \
            node.input.name.lower() == "partition_by":
        node = node.model_copy(update={"input": node.input.model_copy(
            update={"value": _partition_value(node.input.value)})})
    args = tuple(a.model_copy(update={"value": _partition_value(a.value)})
                 if isinstance(a, NamedArg) and a.name.lower() == "partition_by" else a for a in node.args)
    kwargs = tuple((k, _partition_value(v) if k.lower() == "partition_by" else v) for k, v in node.kwargs)
    if args == node.args and kwargs == node.kwargs:
        return node
    return node.model_copy(update={"args": args, "kwargs": kwargs})


def _as_of(*, args: Tuple[Any, ...], kwargs: Tuple[Tuple[str, Any], ...]) -> AsOf:
    if not args and not kwargs:
        return AsOf()
    index = args[0].value if len(args) == 1 and not kwargs and isinstance(args[0], Literal) else None
    if not isinstance(index, Decimal) or index.as_tuple().exponent != 0 or index < 1:
        raise ValueError(f"{AS_OF}(n) takes one positive integer literal: the index counts from 1, so {AS_OF}(1) "
                         f"(or {AS_OF}()) is the instant's first value")
    return AsOf(index=int(index))


def _dispatch_call(
    func_name: str, *, args: Tuple[Any, ...], kwargs: Tuple[Tuple[str, Any], ...], original: str,
) -> ParsedExpr:
    if func_name.lower() in RELATIVE_OPS and not args and not kwargs:
        return RelativeGrain(op=func_name.lower())
    if func_name.lower() == AS_OF:
        return _as_of(args=args, kwargs=kwargs)
    return _with_partition_values(_dispatched_call(func_name, args=args, kwargs=kwargs, original=original))


def _dispatched_call(  # NOSONAR(S3776) — the one call-dispatch ladder (builtin functional aggregation → transform → scalar → date-part alias → unknown-name AggCall deferral); each rung IS the documented dispatch order and splitting them hides it.
    func_name: str, *, args: Tuple[Any, ...], kwargs: Tuple[Tuple[str, Any], ...], original: str,
) -> ParsedExpr:
    # ``agg`` stores the RAW token; ``first``/``last`` dispatch at bind by the operand's type.
    if func_name.lower() == AGG_FUNCTION:
        if kwargs or len(args) != 1 or not isinstance(args[0], (Ref, DottedRef)) or args[0].evaluated:
            if _STATE.statement and len(args) == 1 and not kwargs:
                return AggOf(argument=args[0])
            raise AggArgumentError(expression=original)
        evaluated = args[0].model_copy(update={"evaluated": True})
        if _STATE.refs is not None and id(args[0]) in _STATE.refs:
            _, start, end = _STATE.refs[id(args[0])]
            _STATE.refs[id(evaluated)] = (evaluated, start, end)
        return evaluated
    canonical_agg = normalize_aggregation_name(func_name)
    if canonical_agg in BUILTIN_AGGREGATIONS:
        if not args:
            raise ValueError(
                f"{_unread(original)}: aggregation "
                f"{func_name!r} requires a value argument, e.g. "
                f"{func_name}(field)."
            )
        if canonical_agg in _SCALAR_MIN_MAX and len(args) == 2 and not any(isinstance(a, NamedArg) for a in args):
            scalar = _SCALAR_MIN_MAX[canonical_agg]
            raise ValueError(
                f"{_unread(original)}: {func_name}() with two values is the "
                f"aggregation, not a scalar; use {scalar}{_canonical_call_params(args, ())}."
            )
        source = _validated_agg_source(
            args[0], func_name=func_name, original=original,
        )
        return AggCall(source=source, agg=func_name, args=args[1:], kwargs=kwargs)

    if func_name.lower() in ALL_TRANSFORMS:
        if not args:
            raise ValueError(
                f"{_unread(original)}: transform "
                f"{func_name!r} requires at least one positional argument "
                f"(the value to transform)."
            )
        _reject_bare_star_args(args, kwargs, func_name=func_name, original=original)
        return TransformCall(op=func_name.lower(), input=args[0], args=args[1:], kwargs=kwargs)

    spelling = _SPELLINGS.get(func_name.lower())
    if spelling is None and _STATE.statement_spellings:
        spelling = _STATEMENT_SPELLINGS.get(func_name.lower())
    if spelling is not None:
        bucket = func_name.lower() in ("date_trunc", "timestamp_trunc")
        try:
            if kwargs:
                raise _Problem(f"{func_name}() takes positional arguments only.")
            if not bucket:
                _reject_bare_star_args(args, kwargs, func_name=func_name, original=original)
            elif any(isinstance(a, StarSource) for a in args):
                raise _Problem(f"date_trunc() takes a unit string literal and one value: {DATE_TRUNC_FORM}.")
            built = spelling(args)
        except _Problem as problem:
            message = f"{_unread(original)}: {problem.detail}"
            if bucket:
                message += f" Units: {', '.join(g.value for g in TimeGranularity)} or a datasource granularity."
            unknown = func_name.lower() in _ISO_PARSERS
            deferred = _aggregation_candidate(func_name, args=args, kwargs=kwargs, error=None if unknown else message)
            if deferred is not None:
                return deferred
            if unknown:
                raise UnknownFunctionError(name=func_name, location=original, suggestion=problem.detail) from None
            raise (GranularityCallError if bucket else ValueError)(message) from None
        if isinstance(built, (ScalarCall, Cast)):
            return built.model_copy(update={"written": func_name, "written_args": args})
        return built

    # A renaming spelling is its library function, written as spelled; lower case interns ``COALESCE`` / ``coalesce``.
    registered = SCALAR_SPELLING_REGISTRY.get(func_name.lower())
    library = func_name.lower() if registered is None or registered.dispatch == SPELLING_REWRITE else registered.dispatch
    if library in SCALAR_FUNCTIONS:
        if kwargs:
            message = (
                f"{_unread(original)}: scalar function "
                f"{func_name!r} does not accept keyword arguments. Pass "
                f"values positionally."
            )
            deferred = _aggregation_candidate(func_name, args=args, kwargs=kwargs, error=message)
            if deferred is None:
                raise ValueError(message)
            return deferred
        _reject_bare_star_args(args, kwargs, func_name=func_name, original=original)
        try:
            date_args = _date_args(name=library, args=args, original=original)
        except ValueError as error:
            deferred = _aggregation_candidate(func_name, args=args, kwargs=kwargs, error=str(error))
            if deferred is None:
                raise
            return deferred
        return ScalarCall(name=library, args=date_args, written=func_name)

    part = DATE_PART_ALIASES.get(func_name.lower())
    if part is not None:
        if kwargs or len(args) != 1:
            raise CallArgumentError(
                f"{_unread(original)}: date-part function {func_name!r} "
                f"takes 1 argument; got {len(args) + len(kwargs)}."
            )
        _reject_bare_star_args(args, kwargs, func_name=func_name, original=original)
        return ScalarCall(name="date_part", args=(Literal(value=part.value), args[0]))
    part = SHADOWABLE_PART_CALLS.get(func_name.lower())
    if part is not None and not kwargs and len(args) == 1 and not isinstance(args[0], NamedArg):
        _reject_bare_star_args(args, kwargs, func_name=func_name, original=original)
        return ScalarCall(name="date_part", args=(Literal(value=part.value), args[0]), written=func_name,
                          written_args=args)

    # A sort item wraps any one value, a transform included; the binder judges where it stands.
    if func_name.lower() in SORT_ITEMS and len(args) == 1 and not kwargs and not isinstance(
            args[0], (NamedArg, StarSource)):
        return AggCall(source=args[0], agg=func_name)
    # Unknown name with an aggregatable first arg → AggCall candidate, validated at binding.
    if args and isinstance(args[0], _AGG_SOURCE_KINDS) and not _contains_agg_or_transform(args[0]):
        return AggCall(source=args[0], agg=func_name, args=args[1:], kwargs=kwargs)
    if args and any(isinstance(leaf, AggCall) for leaf in _source_leaves(args[0])):
        source = _validated_agg_source(args[0], func_name=func_name, original=original)
        return AggCall(source=source, agg=func_name, args=args[1:], kwargs=kwargs)

    if func_name.lower() in RESERVED_NAMES:
        raise ReservedFunctionNameError(name=func_name, where=f"{_unread(original)}")
    if func_name.lower() in GRANULARITY_NAMES:
        raise GranularityCallError.no_call_form(func_name.lower(), operand=", ".join(map(canonical_metric_text, args)))
    raise UnknownFunctionError(
        name=func_name,
        location=original,
        suggestion=unknown_call_hint(func_name) or (
            f"{_reader('Mode-B')} accepts the closed scalar allowlist "
            f"({sorted(SCALAR_FUNCTIONS)}), transforms "
            f"({sorted(ALL_TRANSFORMS)}), and aggregations "
            f"(`sum(revenue)`); custom "
            f"aggregation names must be defined on the dataset."
        ),
    )


DATE_TRUNC_FORM = "date_trunc('<unit>', expr)"


def _date_trunc(args: Tuple[Any, ...]) -> ParsedExpr:
    """``date_trunc(unit, x)``: the time bucket of ``x``."""
    if len(args) != 2 or not (isinstance(args[0], Literal) and isinstance(args[0].value, str)) or isinstance(
        args[1], NamedArg,
    ):
        raise _Problem(f"date_trunc() takes a unit string literal and one value: {DATE_TRUNC_FORM}.")
    if _statement_placeholder(args[0].value):
        return DateTrunc(unit=args[0].value, value=args[1])
    unit = args[0].value.lower()
    if unreadable_unit(unit):
        if _STATE.statement:  # refused where the statement's datasource is known
            return DateTrunc(unit=args[0].value, value=args[1])
        raise _Problem(f"unknown date_trunc() unit {args[0].value!r}; use a granularity such as 'month'.")
    return DateTrunc(unit=unit, value=args[1])


def unreadable_unit(unit: str) -> bool:
    """Whether ``unit`` can name no granularity: no identifier, or a name the library reserves."""
    unit = unit.lower()
    return not unit.isidentifier() or (unit not in GRANULARITY_NAMES and (
        unit in RESERVED_SCALAR_NAMES or unit in ALL_TRANSFORMS or normalize_aggregation_name(unit) in BUILTIN_AGGREGATIONS
        or unit in DATE_PART_ALIASES or unit in WEEKDAY_CALLS or unit in SHADOWABLE_PART_CALLS
    ))


def _timestamp_trunc(args: Tuple[Any, ...]) -> ParsedExpr:
    """``TIMESTAMP_TRUNC(x, UNIT)``, ``UNIT`` a bare word: ``date_trunc('unit', x)``."""
    if len(args) != 2 or not isinstance(args[1], Ref) or args[1].quoted:
        raise _Problem("timestamp_trunc() takes one value and a bare unit: TIMESTAMP_TRUNC(expr, MONTH).")
    return _date_trunc((Literal(value=args[1].name), args[0]))


def _json_alias(name: str):
    def build(args: Tuple[Any, ...]) -> ParsedExpr:
        if len(args) != 2:
            raise _Problem(f"{name}(x, path) takes exactly two arguments; for a typed result use "
                           f"json_value(x, path RETURNING <type>).")
        return ScalarCall(name="json_value", args=args)
    return build


def _json_key_list(name: str):
    def build(args: Tuple[Any, ...]) -> ParsedExpr:
        keys = args[1:]
        if not keys or not all(isinstance(k, Literal) and isinstance(k.value, str) for k in keys):
            raise _Problem(f"{name}(x, 'key', …) takes string-literal keys after the value.")
        try:
            path = json_path_text(tuple(check_key(k.value) for k in keys))
        except JsonPathError as e:
            raise _Problem(f"{e}.") from None
        return ScalarCall(name="json_value", args=(args[0], Literal(value=path)))
    return build


def _ossie_unit(node: Any) -> Any:
    """Ossie's bare date unit word (``DATEDIFF(day, …)``) as SLayer's unit literal."""
    if isinstance(node, Ref) and not node.quoted and node.name.lower() in _UNIT_WORDS:
        return Literal(value=node.name.lower())
    return node


def _datediff(args: Tuple[Any, ...]) -> ParsedExpr:
    """Ossie ``DATEDIFF(unit, start, end)`` as ``date_diff``."""
    if len(args) != 3:
        raise _Problem("DATEDIFF takes (unit, start, end).")
    return _dispatch_call("date_diff", args=(_ossie_unit(args[0]), *args[1:]), kwargs=(), original=_STATE.text)


def _dateadd(args: Tuple[Any, ...]) -> ParsedExpr:
    """Ossie ``DATEADD(unit, n, ts)`` as ``date_add(ts, n, unit)``."""
    if len(args) != 3:
        raise _Problem("DATEADD takes (unit, amount, timestamp).")
    return _dispatch_call("date_add", args=(args[2], args[1], _ossie_unit(args[0])), kwargs=(), original=_STATE.text)


def _nvl2(args: Tuple[Any, ...]) -> ParsedExpr:
    """Ossie ``NVL2(e, a, b)`` as ``iif(e IS NOT NULL, a, b)``."""
    if len(args) != 3:
        raise _Problem(f"NVL2 takes (expr, not_null_result, null_result); got {len(args)} arguments.")
    return ScalarCall(name="iif", args=(Cmp(op=_IS_NOT, left=args[0], right=Literal(value=None)), *args[1:]))


def _charindex(args: Tuple[Any, ...]) -> ParsedExpr:
    """Ossie ``CHARINDEX(sub, s)`` as ``instr(s, sub)``."""
    if len(args) != 2:
        raise _Problem(f"CHARINDEX takes (substring, string); got {len(args)} arguments (a start position is not "
                       f"supported).")
    return ScalarCall(name="instr", args=(args[1], args[0]))


#: Ossie's ISO-string parsers → the cast each one is.
_ISO_PARSERS = {"to_date": "DATE", "to_timestamp": "TIMESTAMP_NTZ"}
#: The ISO formats each parser reads of a string literal (lower case).
_ISO_FORMATS = {
    "to_date": frozenset({"yyyy-mm-dd"}),
    "to_timestamp": frozenset({"yyyy-mm-dd", "yyyy-mm-dd hh24:mi:ss", "yyyy-mm-dd hh24:mi:ss.ms",
                               "yyyy-mm-dd hh24:mi:ss.us"}),
}


def _iso_parser_hint(name: str) -> str:
    formats = ", ".join(f"'{f.upper()}'" for f in sorted(_ISO_FORMATS[name.lower()]))
    return (f"{name.upper()}(s) takes one ISO-8601 string and is CAST(s AS {_ISO_PARSERS[name.lower()]}); a format "
            f"string is read only over a string literal and as {formats}, and no other argument count is "
            f"supported.")


def _is_text_literal(node: Any) -> bool:
    """A string literal, or a positional parameter (bound to a string before the statement is read)."""
    return (isinstance(node, Literal) and isinstance(node.value, str)) or isinstance(node, Positional)


def _iso_parser(name: str):
    """Ossie ``TO_DATE(s)`` / ``TO_TIMESTAMP(s)``, and either over a literal with an ISO format, as the ``CAST`` it is."""
    def build(args: Tuple[Any, ...]) -> ParsedExpr:
        iso = len(args) == 2 and _is_text_literal(args[0]) and isinstance(args[1], Literal) and isinstance(
            args[1].value, str) and args[1].value.lower() in _ISO_FORMATS[name]
        if len(args) != 1 and not iso:
            raise _Problem(_iso_parser_hint(name))
        return Cast(source=args[0], type_text=_ISO_PARSERS[name])
    return build


def unknown_call_hint(name: str) -> Optional[str]:
    """Why a call of ``name`` that resolves to nothing is refused, when the name means something else."""
    return _iso_parser_hint(name) if name.lower() in _ISO_PARSERS else part_call_hint(name)


def _current_timestamp(args: Tuple[Any, ...]) -> ParsedExpr:
    """SQL ``CURRENT_TIMESTAMP()`` as ``now()``."""
    if args:
        raise _Problem("CURRENT_TIMESTAMP takes no arguments.")
    return _dispatch_call("now", args=(), kwargs=(), original=_STATE.text)


# The rewriting spellings of ``SCALAR_SPELLING_REGISTRY`` (a renaming one is dispatched as its library function).
_SPELLINGS: Dict[str, Callable[[Tuple[Any, ...]], ParsedExpr]] = {
    "datediff": _datediff,
    "dateadd": _dateadd,
    "current_timestamp": lambda args: _current_timestamp(args),
    "nvl2": _nvl2,
    "charindex": _charindex,
    "to_date": _iso_parser("to_date"),
    "to_timestamp": _iso_parser("to_timestamp"),
    "date_trunc": _date_trunc,
    "json_extract": _json_alias("json_extract"),
    "json_extract_scalar": _json_alias("json_extract_scalar"),
    "json_extract_path_text": _json_key_list("json_extract_path_text"),
    "jsonb_extract_path_text": _json_key_list("jsonb_extract_path_text"),
}


#: Spellings only a SLayer SQL statement reads.
_STATEMENT_SPELLINGS: Dict[str, Callable[[Tuple[Any, ...]], ParsedExpr]] = {"timestamp_trunc": _timestamp_trunc}


def keyword_spelling(node: Any) -> Optional[str]:
    """The name of a ``name = value`` argument, which a scalar call reads as a comparison."""
    if isinstance(node, Cmp) and node.single_eq and isinstance(node.left, Ref) and not node.left.quoted:
        return node.left.name
    return None


def positional_hint(name: str) -> str:
    return f"scalar functions take positional arguments; `{name} = …` here is a comparison."


def comparison_hint(name: str) -> str:
    return f"to pass a comparison instead, write `({name} = …)`."


def call_keywords(call: AggCall | TransformCall) -> List[Tuple[str, Any]]:
    """``call``'s ``name = value`` arguments, lower-cased names, before binding classifies them."""
    named = [(a.name.lower(), a.value) for a in call.args if isinstance(a, NamedArg)]
    return [*named, *((k.lower(), v) for k, v in call.kwargs)]


def classify_arguments(
    items: Sequence[Any], *, parameters: Iterable[str], call: str,
) -> Tuple[Tuple[Any, ...], Tuple[Tuple[str, Any], ...]]:
    """``items`` as ``(positional, keywords)``: a ``NamedArg`` naming one of ``parameters`` (any case) is that
    keyword, any other the comparison ``name = value``."""
    declared = list(parameters)
    positional: List[Any] = []
    keywords: List[Tuple[str, Any]] = []
    for item in items:
        param = match_name(name=item.name, declared=declared, quoted=False) if isinstance(item, NamedArg) else None
        if param is not None:
            if any(k == param for k, _ in keywords):
                raise CallArgumentError(f"{call}() got keyword argument {param!r} more than once.")
            keywords.append((param, item.value))
            continue
        if keywords:
            raise CallArgumentError(f"{call}(): a positional argument follows a keyword argument.")
        positional.append(_named_comparison(item, call=call) if isinstance(item, NamedArg) else item)
    return tuple(positional), tuple(keywords)


def _named_comparison(item: NamedArg, *, call: str) -> Cmp:
    if isinstance(item.value, (tuple, StarSource)) or wildcard_ref(item.value):
        raise CallArgumentError(
            f"{call}(): {item.name!r} is not a parameter of {call}(), so `{item.name} = …` is a comparison, "
            f"which cannot take a list or '*'."
        )
    return Cmp(op="==", left=Ref(name=item.name), right=item.value, single_eq=True)


class RankSortKeys(BaseModel):
    """A rank-family call's sort keys as written: each value and its direction, the first the ranked value."""

    model_config = ConfigDict(frozen=True)

    values: Tuple[Any, ...]
    descending: Tuple[bool, ...]


def is_sort_item(node: Any) -> bool:
    """``node`` is an ``asc(…)`` / ``desc(…)`` sort item."""
    return isinstance(node, AggCall) and node.agg.lower() in SORT_ITEMS and not (
        node.args or node.kwargs or node.filter is not None or node.distinct or node.order)


def rank_sort_keys(*, op: str, value: Any, keywords: Sequence[Tuple[str, Any]]) -> RankSortKeys:
    """A rank-family call's sort keys from its positional ``value`` (``None`` when absent) and keywords."""
    direction = [v for k, v in keywords if k == "direction"]
    order_by = [v for k, v in keywords if k == "order_by"]
    if not order_by:
        if value is None:
            raise TransformArgumentError(summary=f"Transform {op!r} requires the value to transform first.")
        literal = direction[0].value if direction and isinstance(direction[0], Literal) else None
        resolved = rank_direction(op=op, given=bool(direction), value=literal)
        return RankSortKeys(values=(value,), descending=(resolved == "desc",))
    if direction or value is not None:
        raise order_by_conflict(op=op, positional=value is not None, direction=bool(direction))
    items = order_by[0] if isinstance(order_by[0], tuple) else (order_by[0],)
    if not items:
        raise empty_order_by(op=op)
    for item in items:
        if not is_sort_item(item):
            raise bare_sort_item(op=op, written=canonical_metric_text(item))
    return RankSortKeys(values=tuple(i.source for i in items), descending=tuple(i.agg.lower() == "desc" for i in items))


def order_by_items(call: TransformCall) -> Tuple[Any, ...]:
    """The ``order_by=`` items of a rank-family call, as written (empty when it has none)."""
    if call.op not in RANK_FAMILY_TRANSFORMS:
        return ()
    named = [*((a.name, a.value) for a in (call.input, *call.args) if isinstance(a, NamedArg)), *call.kwargs]
    found = [v for k, v in named if k.lower() == "order_by"]
    if not found:
        return ()
    return found[0] if isinstance(found[0], tuple) else (found[0],)


def refuse_stray_sort_items(tree: Any) -> None:
    """Refuse an ``asc(…)`` / ``desc(…)`` anywhere but a rank-family ``order_by=`` item."""
    nodes = list(walk_parsed(tree))
    items = {id(i) for n in nodes if isinstance(n, TransformCall) for i in order_by_items(n) if is_sort_item(i)}
    for node in nodes:
        if isinstance(node, AggCall) and node.agg.lower() in SORT_ITEMS and id(node) not in items:
            raise sort_item_outside_order_by(written=canonical_metric_text(node))


# Position of the count argument of the date-offset calls.
_COUNT_ARG = {"date_add": 1, "interval": 0}


def _date_args(*, name: str, args: Tuple[Any, ...], original: str) -> Tuple[Any, ...]:
    """Validate and lower-case a date scalar's unit word; fold a negated numeric count literal."""
    out = list(args)
    unit = DATE_UNIT_ARGS.get(name)
    if unit is not None and unit[0] < len(out):
        pos, vocab = unit
        words = tuple(v.value for v in vocab)
        # A statement's placeholder stands where the unit literal does, read as that unit once bound.
        if not (_STATE.statement and isinstance(out[pos], Placeholder)):
            out[pos] = Literal(value=_unit_word(out[pos], name=name, words=words, original=original))
    count_pos = _COUNT_ARG.get(name)
    if count_pos is not None and count_pos < len(out):
        out[count_pos] = _folded(out[count_pos])
    return tuple(out)


def _unit_word(arg: Any, *, name: str, words: Tuple[str, ...], original: str) -> str:
    """The canonical lower-case unit (or ``date_part`` part) word of ``arg``, one of ``words``."""
    placeholder = getattr(arg, "value", None)  # a string literal's text
    if isinstance(placeholder, str) and _statement_placeholder(placeholder):
        return placeholder
    accepted = ", ".join(words)
    what = "part" if name == "date_part" else "unit"
    if name == "date_part" and _bare_part(arg, words=words):
        arg = Literal(value=arg.name)
    if not (isinstance(arg, Literal) and isinstance(arg.value, str)):
        spelled = keyword_spelling(arg)
        raise ValueError(
            f"{_unread(original)}: the {what} of {name}() must be a "
            f"string literal, one of: {accepted}." + (f" Note: {positional_hint(spelled)}" if spelled else "")
        )
    word = _part_word(arg.value, original=original) if name == "date_part" else arg.value.lower()
    if word not in words:
        raise ValueError(
            f"{_unread(original)}: unknown {name}() {what} "
            f"{arg.value!r}; accepted: {accepted}."
        )
    return word


def unit_problem(name: str, value: Any) -> Optional[str]:
    """Why ``value`` is no unit (or ``date_part`` part) of date scalar ``name``; ``None`` when it is one."""
    unit = DATE_UNIT_ARGS.get(name)
    if unit is None:
        return None
    try:
        _unit_word(Literal(value=value) if isinstance(value, str) else value, name=name,
                   words=tuple(v.value for v in unit[1]), original=name)
    except ValueError as problem:
        return str(problem).split(": ", 1)[-1]
    return None


def _part_word(value: str, *, original: str) -> str:
    """``date_part``'s part word ``value``, lower-cased and its alias resolved; an ambiguous weekday name refused."""
    word = value.lower()
    if word in AMBIGUOUS_WEEKDAY_NAMES:
        raise ValueError(f"{_unread(original)}: {part_call_hint(value)}")
    alias = DATE_PART_ALIASES.get(word) or PART_ONLY_WORDS.get(word)
    return alias.value if alias is not None else word


def _bare_part(arg: Any, *, words: Tuple[str, ...]) -> bool:
    """Whether ``arg`` is an unquoted word naming a date part (or its alias), as ``EXTRACT`` takes it."""
    if not isinstance(arg, Ref) or arg.quoted or arg.evaluated:
        return False
    word = arg.name.lower()
    return word in words or word in DATE_PART_ALIASES or word in AMBIGUOUS_WEEKDAY_NAMES or word in PART_ONLY_WORDS


def _folded(node: Any) -> Any:
    """``-<numeric literal>`` as one negative literal, so both count spellings intern alike."""
    if (
        isinstance(node, UnaryOp) and node.op == "-"
        and isinstance(node.operand, Literal) and isinstance(node.operand.value, Decimal)
    ):
        return Literal(value=-node.operand.value)
    return node


def _is_interval(node: Any) -> bool:
    return isinstance(node, ScalarCall) and node.name == "interval"


def _interval_as_date_add(*, op: str, left: Any, right: Any) -> Optional[ScalarCall]:
    """``x + interval(n, u)`` / ``interval(n, u) + x`` / ``x - interval(n, u)`` as ``date_add``; an interval may be
    multiplied by a number."""
    if op not in ("+", "-"):
        return None
    left, right = _scaled_interval(left), _scaled_interval(right)
    if _is_interval(left) == _is_interval(right):
        return None
    if op == "-" and _is_interval(left):
        return None
    interval, base = (right, left) if _is_interval(right) else (left, right)
    if len(interval.args) != 2:
        raise ValueError(check_scalar_arity(name="interval", argc=len(interval.args)))
    count, unit = interval.args
    if op == "-":
        count = _folded(UnaryOp(op="-", operand=count))
    return ScalarCall(name="date_add", args=(base, count, unit))


def _scaled_interval(node: Any) -> Any:
    """``k * interval(n, u)`` / ``interval(n, u) * k`` as ``interval(k * n, u)``, else ``node``."""
    if not isinstance(node, Arith) or node.op != "*" or _is_interval(node.left) == _is_interval(node.right):
        return node
    interval, factor = (node.right, node.left) if _is_interval(node.right) else (node.left, node.right)
    if len(interval.args) != 2:
        return node
    count, unit = interval.args
    factor = _folded(factor)
    if isinstance(count, Literal) and count.value == 1:
        product = factor
    elif isinstance(count, Literal) and isinstance(count.value, Decimal) and isinstance(factor, Literal) \
            and isinstance(factor.value, Decimal):
        product = Literal(value=factor.value * count.value)
    else:
        product = Arith(op="*", left=factor, right=count)
    return ScalarCall(name="interval", args=(product, unit))


def walk_parsed(node: Any) -> Iterator[Any]:
    """Every node of a parsed tree once (a shared node, as under ``BETWEEN``, too), including call args, kwargs, agg
    sources and filters."""
    yield from _walk_parsed(node, seen=set())


def _walk_parsed(node: Any, *, seen: set) -> Iterator[Any]:
    if isinstance(node, tuple):
        for item in node:
            yield from _walk_parsed(item, seen=seen)
        return
    if not isinstance(node, _BaseNode) or id(node) in seen:
        return
    seen.add(id(node))
    yield node
    for field in type(node).model_fields:
        # ``written_args`` records a spelling as written; ``args`` is the tree.
        if field != "written_args":
            yield from _walk_parsed(getattr(node, field), seen=seen)


def unknown_calls(expr: str | ParsedExpr, *, declared: AbstractSet[str],
                  judged: Callable[[AggCall], bool] = lambda _call: True) -> List[str]:
    """The names, as written, of ``expr``'s calls SLayer does not know: not built in, a library function, a granularity,
    a sort item or in ``declared`` (case-folded), and ``judged``; a text the reader refuses for one names it, else none."""
    if isinstance(expr, str):
        try:
            expr = parse_expr(expr)
        except UnknownFunctionError as exc:
            return [exc.name]
        except ValueError:
            return []
    return list(dict.fromkeys(
        n.agg for n in walk_parsed(expr) if isinstance(n, AggCall) and n.library_error is None
        and normalize_aggregation_name(n.agg) not in BUILTIN_AGGREGATIONS and n.agg.lower() not in GRANULARITY_NAMES
        and n.agg.lower() not in SORT_ITEMS and n.agg.casefold() not in declared and judged(n)))


def unknown_calls_reason(names: Sequence[str]) -> str | None:
    """Why a text calling ``names`` (:func:`unknown_calls`) is not evaluable; ``None`` for none."""
    return f"calls {', '.join(names)}, which SLayer does not know" if names else None


# ---------------------------------------------------------------------------
# Readers
# ---------------------------------------------------------------------------


def drop_root_hop(hops: Sequence[str], root: Optional[str], *, head_quoted: bool) -> Tuple[str, ...]:
    """A reference's relationship ``hops`` without a leading qualifier naming the query root ``root`` (exactly when
    ``head_quoted``, else in any case)."""
    hops = tuple(hops)
    return (
        hops[1:] if root is not None and hops and match_name(name=hops[0], declared=[root], quoted=head_quoted)
        else hops
    )


def drop_root_qualifier(parts: Sequence[str], root: Optional[str], *, quoted: Sequence[bool]) -> Tuple[str, ...]:
    """``parts`` without a leading qualifier naming the query root ``root`` (``r.x`` ≡ ``x``); ``quoted`` flags
    each quoted segment."""
    parts = tuple(parts)
    if len(parts) < 2:
        return parts
    return (*drop_root_hop(parts[:-1], root, head_quoted=bool(quoted[:1]) and quoted[0]), parts[-1])


def wildcard_ref(node: Any) -> TypeGuard[DottedRef]:
    """``<path>.*``: a dotted ref whose last segment is an unquoted ``*`` (a quoted one names a field)."""
    return isinstance(node, DottedRef) and node.parts[-1:] == ("*",) and not node.quoted_at(len(node.parts) - 1)


def column_ref(*heads: str, name: str, evaluated: bool = False) -> DottedRef:
    """Column ``name`` of the relation path ``heads``: a name, never the row wildcard."""
    star = name == "*"
    return DottedRef(parts=(*heads, name), quoted=star, quoted_parts=(*(False for _ in heads), True) if star else (),
                     evaluated=evaluated)


def leaf_quoted(node: "Ref | DottedRef") -> bool:
    """Whether a ref's last segment was double-quoted."""
    return node.quoted if isinstance(node, Ref) else node.quoted_at(len(node.parts) - 1)


def rebased_ref(ref: DottedRef, rest: Tuple[str, ...]) -> Any:
    """``ref`` spelled as ``rest``, its leaf's quoting kept; a lone wildcard is the star."""
    if rest == ("*",) and wildcard_ref(ref):
        return StarSource()
    quoted = leaf_quoted(ref)
    if len(rest) == 1:
        return Ref(name=rest[0], quoted=quoted, evaluated=ref.evaluated)
    return DottedRef(parts=rest, quoted_parts=(*(False,) * (len(rest) - 1), quoted), quoted=quoted,
                     evaluated=ref.evaluated)


def dotted_quoting(node: Any) -> Tuple[bool, ...]:
    """Each segment's quoted flag of a parsed ``Ref`` / ``DottedRef``."""
    if isinstance(node, Ref):
        return (node.quoted,)
    return tuple(node.quoted_at(i) for i in range(len(node.parts)))


def root_relative(parsed: Any, root: Optional[str]) -> Any:
    """``parsed`` with each reference's root qualifier dropped."""
    return parsed if root is None else _root_relative(parsed, root=root, memo={})


def _root_relative(node: Any, *, root: str, memo: Dict[int, Any]) -> Any:
    if isinstance(node, tuple):
        return tuple(_root_relative(item, root=root, memo=memo) for item in node)
    if not isinstance(node, _BaseNode):
        return node
    if id(node) not in memo:
        if isinstance(node, DottedRef):
            all_quoted = dotted_quoting(node)
            parts = drop_root_qualifier(node.parts, root, quoted=all_quoted)
            quoted_parts = all_quoted[len(node.parts) - len(parts):]
            if parts == ("*",) and wildcard_ref(node):
                memo[id(node)] = StarSource()
            elif len(parts) == 1:
                memo[id(node)] = Ref(name=parts[0], quoted=quoted_parts[0], evaluated=node.evaluated)
            else:
                memo[id(node)] = node.model_copy(update={
                    "parts": parts, "quoted_parts": quoted_parts, "quoted": any(quoted_parts),
                })
        else:
            memo[id(node)] = node.model_copy(
                update={f: _root_relative(getattr(node, f), root=root, memo=memo) for f in type(node).model_fields},
            )
    return memo[id(node)]


def referenced_paths(parsed: Any) -> Iterator[Tuple[str, ...]]:
    """The path of each reference in ``parsed``; a quoted identifier is the one name it spells."""
    for node in walk_parsed(parsed):
        if isinstance(node, Ref):
            yield (node.name,)
        elif isinstance(node, DottedRef):
            yield node.parts


def text_references(text: str) -> List[Tuple[Tuple[str, ...], Tuple[bool, ...]]]:
    """Each reference of Mode-B template ``text``, as its path and each segment's quoted flag; none when it does not
    parse (binding reports it)."""
    try:
        parsed = parse_template(text)
    except Exception:  # noqa: BLE001 — unparseable text reads nothing
        return []
    return [
        ((node.name,) if isinstance(node, Ref) else tuple(node.parts), dotted_quoting(node))
        for node in walk_parsed(parsed) if isinstance(node, (Ref, DottedRef))
    ]


class ReferenceReading(BaseModel):
    """One reference read from text: its segments, unescaped, and each segment's quoted flag."""

    model_config = ConfigDict(frozen=True)

    parts: Tuple[str, ...]
    quoted: Tuple[bool, ...]


@lru_cache(maxsize=8192)
def reference_reading(text: str) -> Optional[ReferenceReading]:
    """``text`` read as exactly one reference, bare or double-quoted per segment, else ``None``; a keyword or reserved
    name stands alone as one bare or quoted segment."""
    stripped = text.strip()
    try:
        parsed = _probe_tree(stripped)
    except Exception:  # noqa: BLE001 — not one parseable reference
        parsed = None
    if parsed is not None:
        reading = _reference_reading(parsed)
        if reading is None or any(p == "*" and not q for p, q in zip(*reading)):
            return None
        return ReferenceReading(parts=reading[0], quoted=reading[1])
    quoted = quoted_segment(stripped)
    if quoted is not None:
        return ReferenceReading(parts=(quoted,), quoted=(True,))
    if stripped.isidentifier():
        return ReferenceReading(parts=(unicodedata.normalize("NFKC", stripped),), quoted=(False,))
    return None


class LocatedReference(BaseModel):
    """A reference of a text at ``text[start:end]``: its reading."""

    model_config = ConfigDict(frozen=True)

    start: int
    end: int
    reading: ReferenceReading


def located_references(text: str) -> Tuple[LocatedReference, ...]:
    """The references of Mode-B template ``text`` with their offsets, in source order; none when it does not parse."""
    try:
        parsed, spans = reference_spans(_bound_strings(text))
    except Exception:  # noqa: BLE001 — unparseable text reads nothing
        return ()
    out = []
    for node in walk_parsed(parsed):
        reading = _reference_reading(node)
        span = spans.get(id(node))
        if reading is not None and span is not None:
            out.append(LocatedReference(start=span[0], end=span[1],
                                        reading=ReferenceReading(parts=reading[0], quoted=reading[1])))
    return tuple(sorted(set(out), key=lambda r: r.start))


def entity_segments(text: str) -> Optional[Tuple[str, ...]]:
    """The names of an entity reference: a leading datasource name as written (it may hold a hyphen), each further
    segment read as a reference reads it; ``None`` when ``text`` is none."""
    reading = reference_reading(text)
    if reading is not None:
        return reading.parts
    head, dot, rest = text.strip().partition(".")
    if not head or head.startswith('"') or '"' in head:
        return None
    tail = reference_reading(rest) if dot else None
    if dot and tail is None:
        return None
    return (head, *(tail.parts if tail is not None else ()))


def name_segments(text: str) -> Tuple[str, ...]:
    """The segments of a name SLayer spelled as a reference; text that reads as none is one name."""
    reading = reference_reading(text)
    return reading.parts if reading is not None else (text,)


def lone_name(text: str) -> Optional[Tuple[str, bool]]:
    """``(name, quoted)`` when ``text`` is one unqualified name, bare or double-quoted, else ``None``."""
    reading = reference_reading(text)
    if reading is None or len(reading.parts) != 1:
        return None
    return reading.parts[0], reading.quoted[0]


def text_paths(text: str, *, root: Optional[str]) -> List[Tuple[str, ...]]:
    """The path of each of ``text_references``, relative to ``root``."""
    return [drop_root_qualifier(parts, root, quoted=quoted) for parts, quoted in text_references(text)]


_RUN_RE = re.compile(_RUN)
_RUN_CHAR_RE = re.compile(_RUN_CHAR)


def _is_path_head(text: str, *, start: int, end: int) -> bool:
    """The bare word ``text[start:end]`` opens a dotted path: no word or ``.`` before it, a ``.`` and a segment after."""
    before = text[:start].rstrip()
    after = text[end:].lstrip()
    if (start and _RUN_CHAR_RE.match(text[start - 1])) or before.endswith(".") or not after.startswith("."):
        return False
    segment = after[1:].lstrip()
    return bool(segment) and (segment[0] in '"*' or _RUN_RE.match(segment) is not None)


_PLACEHOLDER_RE = re.compile(r"\{[^{}]*\}")


def _is_bare_ref(text: str, *, start: int, end: int) -> bool:
    """The word ``text[start:end]`` stands alone: no word or ``.`` before it, no ``.`` or call after it."""
    before = text[:start].rstrip()
    after = text[end:].lstrip()
    return not ((start and _RUN_CHAR_RE.match(text[start - 1])) or before.endswith(".") or after.startswith((".", "(")))


def respell_bare_names(text: str, *, respell: Callable[[str], Optional[str]]) -> str:
    """``text`` with each unquoted bare reference ``respell`` maps to new text replaced, every other byte kept;
    text that does not parse is returned unchanged."""
    try:
        parsed = parse_template(text)
    except Exception:  # noqa: BLE001 — unparseable text is left for binding to report
        return text
    names = {n.name for n in walk_parsed(parsed) if isinstance(n, Ref)}
    out: List[str] = []
    last = 0
    for region in (r for r in _regions(text) if r.kind == "code") if names else ():
        placeholders = [m.span() for m in _PLACEHOLDER_RE.finditer(text, region.start, region.end)]
        for word in _RUN_RE.finditer(text, region.start, region.end):
            new = respell(word.group()) if word.group() in names else None
            inside = any(a <= word.start() < b for a, b in placeholders)
            if new is None or inside or not _is_bare_ref(text, start=word.start(), end=word.end()):
                continue
            out += [text[last:word.start()], new]
            last = word.end()
    return "".join([*out, text[last:]])


def respell_path_heads(
    text: str, *, respell: Callable[[str], Optional[str]], respell_quoted: Optional[Callable[[str], Optional[str]]] = None,
) -> str:
    """``text`` with each unquoted dotted-path head ``respell`` maps to a new spelling replaced (each double-quoted one
    ``respell_quoted`` maps, given its unquoted name), every other byte kept; text that does not parse is returned
    unchanged."""
    try:
        parse_template(text)
    except Exception:  # noqa: BLE001 — unparseable text is left for binding to report
        return text
    out: List[str] = []
    last = 0
    for start, end, new in _head_respellings(text, respell=respell, respell_quoted=respell_quoted):
        out += [text[last:start], new]
        last = end
    return "".join([*out, text[last:]])


def respell_references(text: str, *, respell: Callable[[Any], Optional[Any]]) -> str:
    """``text`` with each reference node (``Ref``, ``DottedRef``, ``*``) that ``respell`` maps to a tree replaced by that
    tree written canonically (to a string: by that text), parenthesised unless it is a reference; every other byte
    kept. Raises ``ValueError`` when ``text`` does not parse."""
    parsed, spans = reference_spans(_bound_strings(text))
    replaced: Dict[Tuple[int, int], str] = {}
    for node in walk_parsed(parsed):
        span = spans.get(id(node))
        if span is None or (new := respell(node)) is None:
            continue
        written = new if isinstance(new, str) else canonical_metric_text(new)
        if not isinstance(new, (Ref, DottedRef, StarSource)):
            written = f"({written})"
        replaced[span] = written
    out: List[str] = []
    last = 0
    for (start, end), written in sorted(replaced.items()):
        out += [text[last:start], written]
        last = end
    return "".join([*out, text[last:]])


class _Unwritable(Exception):
    """A respelling ``respell_portable`` cannot write from the spans it read."""


def _count_number(value: Any) -> str:
    if not isinstance(value, Decimal):
        raise _Unwritable(value)
    written = str(value)
    # An exponent-form count stays in exponent form: its digits are never expanded.
    return str(int(value)) if "E" not in written and value == value.to_integral_value() else written


class _PortableWriter:
    """Writes ``text`` with its recorded constructs respelled, outermost first; every other byte kept."""

    def __init__(self, text: str, table: _PortableSpans, found: List[Tuple[Any, _Respelling]]) -> None:
        self.text, self.table, self.found = text, table, found

    def region(self, lo: int, hi: int) -> str:
        inner = [f for f in self.found if lo <= f[1].whole[0] and f[1].whole[1] <= hi]
        outer = sorted((f for f in inner if not any(
            o is not f and o[1].whole[0] <= f[1].whole[0] and f[1].whole[1] <= o[1].whole[1] for o in inner)),
            key=lambda f: f[1].whole[0])
        out: List[str] = []
        cursor = lo
        for node, respelling in outer:
            if respelling.whole[0] < cursor:
                raise _Unwritable(respelling)
            out += [self.text[cursor:respelling.whole[0]], self.construct(node, respelling)]
            cursor = respelling.whole[1]
        return "".join([*out, self.text[cursor:hi]])

    def node(self, node: Any) -> str:
        span = self.table.span(node)
        if span is None:
            raise _Unwritable(node)
        return self.region(*span)

    def construct(self, node: Any, respelling: _Respelling) -> str:
        inner = self.region(*respelling.inner)
        if respelling.type_span is not None:
            return f"CAST({inner} AS {self.text[respelling.type_span[0]:respelling.type_span[1]]})"
        _base, count, unit = node.args
        return f"DATEADD({unit.value}, {self.count(count)}, {inner})"

    def count(self, node: Any) -> str:
        if isinstance(node, Literal):
            return _count_number(node.value)
        if self.table.span(node) is not None:
            return self.node(node)
        if isinstance(node, UnaryOp) and node.op == "-":
            return f"-({self.count(node.operand)})"
        if isinstance(node, Arith) and node.op == "*" and isinstance(node.right, Literal):
            return f"{self.node(node.left)} * {_count_number(node.right.value)}"
        raise _Unwritable(node)


def respell_portable(text: str) -> str:
    """``text`` with each ``INTERVAL`` arithmetic respelled ``DATEADD(unit, n, x)`` and each ``x::type`` cast
    ``CAST(x AS type)``, every other byte kept; unchanged when it holds none, does not parse, or the respelling does not
    read as the same tree with the same variable lookups."""
    if "interval" not in text.lower() and "::" not in text:
        return text
    try:
        rewritten = _portable_rewrite(text)
        same = rewritten != text and parse_template(rewritten) == parse_template(text) \
            and _binding_lookups(rewritten) == _binding_lookups(text)
    except (_Unwritable, ValueError):
        return text
    return rewritten if same else text


def _binding_lookups(text: str) -> List[Tuple[bool, str]]:
    """Each brace pair binding looks up in ``text``, with whether it sits in a string literal, sorted."""
    return sorted((in_string, m.group(0)) for m, in_string in _lookups(
        text, [r for r in _regions(text) if r.kind in _BINDING_KINDS]))


def _portable_rewrite(text: str) -> str:
    bound = _bound_strings(text)
    with _PARSE_LOCK:
        _STATE.reset(bound)
        table = _STATE.portable = _PortableSpans(_mask_placeholders(bound))
        try:
            parsed = _parse_tree(bound)
        finally:
            _STATE.portable = None
    found = [table.constructs[id(n)] for n in walk_parsed(parsed)
             if id(n) in table.constructs and table.constructs[id(n)][0] is n]
    return _PortableWriter(text, table, found).region(0, len(text))


def _head_respellings(
    text: str, *, respell: Callable[[str], Optional[str]], respell_quoted: Optional[Callable[[str], Optional[str]]],
) -> Iterator[Tuple[int, int, str]]:
    """``(start, end, new spelling)`` of each path head of ``text`` to replace, in order."""
    regions = _regions(text)
    blanked = _blanked(text, regions)
    renames = {"code": respell, "ident": respell_quoted}
    for region in regions:
        rename = renames.get(region.kind)
        if rename is not None:
            yield from _region_respellings(text, blanked=blanked, region=region, rename=rename)


def _region_respellings(
    text: str, *, blanked: str, region: _Region, rename: Callable[[str], Optional[str]],
) -> Iterator[Tuple[int, int, str]]:
    """``_head_respellings`` within one code or ``"…"`` identifier region."""
    if region.kind == "ident":
        names = [(region.start, region.end, text[region.start + 1:region.end - 1].replace('""', '"'))]
    else:
        names = [(w.start(), w.end(), w.group()) for w in _RUN_RE.finditer(text, region.start, region.end)]
    for start, end, name in names:
        if not _is_path_head(blanked, start=start, end=end):
            continue
        new = rename(name)
        if new is not None and new != text[start:end]:
            yield start, end, new


class CallSource(BaseModel):
    """A whole-text call ``f(a, …)`` as written: its callee path (a ``{var}`` callee as written) and each
    argument's source text."""

    model_config = ConfigDict(frozen=True)

    callee: Tuple[str, ...]
    arguments: Tuple[str, ...]


@lru_cache(maxsize=4096)
def call_source(text: str) -> Optional[CallSource]:
    """``text`` (a template) as one call with its callee's and arguments' source text, else ``None``."""
    with _PARSE_LOCK:
        _STATE.reset(text)
        try:
            callee, located = _LOCATED_CALL.parse_string(_mask_placeholders(_bound_strings(text)), parse_all=True)
        except Exception:  # noqa: BLE001 — not a well-formed call
            return None
    words = callee[1][0]
    return CallSource(
        callee=(text[callee[0]:callee[-1]],) if isinstance(words, str) else tuple(w.name for w in words),
        arguments=tuple(text[arg[0]:arg[-1]].strip() for arg in located),
    )


# ---------------------------------------------------------------------------
# Canonical text rendering + entity-ref splitting
# ---------------------------------------------------------------------------


_CANONICAL_OPS = {"==": "="}
_STATEMENT_OPS = {"==": "=", "!=": "<>"}


class _Style(Enum):
    """How the renderer spells: canonical with written quoting kept, or canonical quote-blind (identity)."""

    CANONICAL = "canonical"
    IDENTITY = "identity"
    #: Canonical, as a SLayer SQL statement spells it.
    STATEMENT = "statement"


def _is_null(node: Any) -> bool:
    return isinstance(node, Literal) and node.value is None


def _argument_text(node: Any, *, style: _Style) -> str:
    """A non-scalar call's argument: a ``name = value`` comparison parenthesised, so it never reads as a keyword."""
    text = _render(node, style=style)
    if (isinstance(node, Cmp) and node.op == "==" and isinstance(node.left, Ref)
            and not _reference_text(node.left, style=style).startswith('"')):
        return f"({text})"
    return text


def _canonical_call_params(
    args: Tuple[Any, ...], kwargs: Tuple[Tuple[str, Any], ...], *, bare_direction: bool = False, style: _Style = _Style.CANONICAL,
) -> str:
    parts = [
        _canonical_kwarg(a.name, a.value, bare_direction=bare_direction, style=style) if isinstance(a, NamedArg)
        else _argument_text(a, style=style)
        for a in args
    ]
    parts += [_canonical_kwarg(k, v, bare_direction=bare_direction, style=style) for k, v in kwargs]
    return f"({', '.join(parts)})" if parts else ""


def _canonical_kwarg(name: str, value: Any, *, bare_direction: bool, style: _Style) -> str:
    """``name=value``; a transform's recognised ``direction`` renders normalised."""
    if bare_direction and name == "direction" and isinstance(value, Literal):
        direction = normalize_direction(value.value)
        if direction is not None:
            return f"direction='{direction}'"
    return f"{name}={_canonical_kwarg_text(value, style=style)}"


def _canonical_kwarg_text(value: Any, *, style: _Style) -> str:
    if isinstance(value, tuple):
        return f"[{', '.join(_render(v, style=style) for v in value)}]"
    return _render(value, style=style)


def _quoted_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _identifier_text(name: str) -> str:
    return name if name.isidentifier() else _quoted_identifier(name)


def _probe_tree(text: str) -> Any:
    """``text`` parsed under its own scratch state, so a parse action may call it mid-parse."""
    global _STATE
    with _PARSE_LOCK:
        outer, _STATE = _STATE, _State()
        try:
            _STATE.reset(text)
            return _parse_tree(text)
        finally:
            _STATE = outer


@lru_cache(maxsize=4096)
def _reads_back_bare(name: str, *, head: bool) -> bool:
    """Whether ``name`` written bare reads back as that unquoted segment: alone at a path's head, else after a dot."""
    try:
        parsed = _probe_tree(name if head else f"x.{name}")
    except Exception:  # noqa: BLE001 — any failure to read back means it must be quoted
        return False
    if head:
        return isinstance(parsed, Ref) and parsed.name == name and not parsed.quoted and not parsed.evaluated
    return isinstance(parsed, DottedRef) and parsed.parts == ("x", name) and not parsed.quoted and not parsed.evaluated


def _segment_text(name: str, *, quoted: bool, head: bool, style: _Style) -> str:
    if style not in (_Style.CANONICAL, _Style.STATEMENT):
        return _identifier_text(name)
    return _quoted_identifier(name) if quoted or not _reads_back_bare(name, head=head) else name


def _path_segment_text(node: DottedRef, i: int, *, style: _Style) -> str:
    """Segment ``i`` of a dotted path; a ``*`` segment is the star unless written quoted (canonical style)."""
    part, quoted = node.parts[i], node.quoted_at(i)
    if part == "*" and not (quoted and style in (_Style.CANONICAL, _Style.STATEMENT)):
        return part
    return _segment_text(part, quoted=quoted, head=i == 0, style=style)


def _reference_text(node: Ref | DottedRef, *, style: _Style) -> str:
    if isinstance(node, Ref):
        return _segment_text(node.name, quoted=node.quoted, head=True, style=style)
    return ".".join(_path_segment_text(node, i, style=style) for i in range(len(node.parts)))


_P_OR, _P_AND, _P_NOT, _P_CMP, _P_ADD, _P_MUL, _P_UNARY, _P_ATOM = range(1, 9)
_ARITH_PREC = {"+": _P_ADD, "-": _P_ADD, "*": _P_MUL, "/": _P_MUL, "%": _P_MUL}


def _written_in(node: Any, *, style: _Style) -> bool:
    """Whether ``node`` renders as ``x in y``: a list membership."""
    del style
    return isinstance(node, ScalarCall) and node.list_membership is not None


def _precedence(node: Any, *, style: _Style) -> int:
    if _written_in(node, style=style):
        return _P_CMP
    if isinstance(node, BoolOp):
        return _P_OR if node.op == "or" else _P_AND
    if isinstance(node, UnaryOp):
        return _P_NOT if node.op == "not" else _P_UNARY
    if isinstance(node, Cmp):
        return _P_CMP
    if isinstance(node, Arith):
        return _ARITH_PREC[node.op]
    if isinstance(node, Literal) and isinstance(node.value, Decimal) and node.value.is_signed():
        return _P_UNARY
    return _P_ATOM


def _operand_text(node: Any, *, minimum: int, style: _Style) -> str:
    """``node``'s canonical text, parenthesised when it binds looser than ``minimum``."""
    text = _render(node, style=style)
    return f"({text})" if _precedence(node, style=style) < minimum else text


# Openings of a right-hand side an earlier ``IN`` form takes: parentheses, brackets, a placeholder, a string.
_VALUE_LIST_OPENINGS = ("(", "[", "{", "'")


def _membership_text(call: ScalarCall, *, style: _Style) -> str:
    """``x in y``; ``x = ANY(y)`` when ``in`` would read ``y``'s text as a value list."""
    value, member = call.args
    left = _operand_text(member, minimum=_P_CMP + 1, style=style)
    right = _operand_text(value, minimum=_P_CMP + 1, style=style)
    return f"{left} = ANY({right})" if right.startswith(_VALUE_LIST_OPENINGS) else f"{left} in {right}"


def canonical_metric_text(parsed: Any) -> str:
    """Render a ``ParsedExpr`` to canonical functional text that parses back to the same tree, quoting included."""
    return _render(parsed, style=_Style.CANONICAL)


def statement_text(parsed: Any) -> str:
    """``parsed`` as a SLayer SQL statement spells it (``<>`` for inequality)."""
    return _render(parsed, style=_Style.STATEMENT)


def quote_blind_metric_text(parsed: Any) -> str:
    """The canonical text with written quoting ignored: tells expressions apart before binding. Never parsed."""
    return _render(parsed, style=_Style.IDENTITY)


def _render(parsed: Any, *, style: _Style) -> str:  # NOSONAR(S3776) — flat per-node-kind rendering table; each branch is one spelling rule.
    if isinstance(parsed, SUBQUERY_NODES):
        return _subquery_text(parsed, style=style)
    if isinstance(parsed, (Ref, DottedRef)):
        text = _reference_text(parsed, style=style)
        return f"AGG({text})" if parsed.evaluated else text
    if isinstance(parsed, StarSource):
        return "*"
    if isinstance(parsed, Literal):
        if isinstance(parsed.value, str):
            return "'" + parsed.value.replace("'", "''") + "'"
        return "NULL" if parsed.value is None else str(parsed.value)
    if isinstance(parsed, TemporalLiteral):
        return f"{parsed.kind.upper()} '{parsed.text}'"
    if isinstance(parsed, (Placeholder, BoundVariable)):
        return f"{{{parsed.name}}}"
    if isinstance(parsed, Positional):
        return f"${parsed.number}"
    if isinstance(parsed, TupleLit):
        return f"({', '.join(_render(e, style=style) for e in parsed.elements)})"
    if isinstance(parsed, ArrayLit):
        return f"[{', '.join(_render(e, style=style) for e in parsed.elements)}]"
    if isinstance(parsed, AggCall):
        return _canonical_agg_text(parsed, style=style)
    if isinstance(parsed, TransformCall):
        inner = _argument_text(parsed.input, style=style)
        params = _canonical_call_params(parsed.args, parsed.kwargs, bare_direction=True, style=style)
        return f"{parsed.op}({inner}{', ' + params[1:-1] if params else ''})"
    if _written_in(parsed, style=style):
        return _membership_text(parsed, style=style)
    if isinstance(parsed, ScalarCall):
        return f"{parsed.name}({', '.join(_render(a, style=style) for a in parsed.args)})"
    if isinstance(parsed, DateTrunc):
        return f"date_trunc('{parsed.unit}', {_render(parsed.value, style=style)})"
    if isinstance(parsed, NamedArg):
        return f"{parsed.name}={_canonical_kwarg_text(parsed.value, style=style)}"
    if isinstance(parsed, Cast):
        fn = "TRY_CAST" if parsed.try_ else "CAST"
        return f"{fn}({_render(parsed.source, style=style)} AS {parsed.type_text})"
    if isinstance(parsed, (Arith, Cmp)):
        prec = _precedence(parsed, style=style)
        left = _operand_text(parsed.left, minimum=prec + 1 if isinstance(parsed, Cmp) else prec, style=style)
        if isinstance(parsed, Cmp) and parsed.op in ("is", _IS_NOT) and _is_null(parsed.right):
            return f"{left} {parsed.op.upper()} NULL"
        right = _operand_text(parsed.right, minimum=prec + 1, style=style)
        ops = _STATEMENT_OPS if style is _Style.STATEMENT else _CANONICAL_OPS
        return f"{left} {ops.get(parsed.op, parsed.op)} {right}"
    if isinstance(parsed, UnaryOp):
        operand = _operand_text(parsed.operand, minimum=_precedence(parsed, style=style) + 1, style=style)
        return f"not {operand}" if parsed.op == "not" else f"{parsed.op}{operand}"
    if isinstance(parsed, BoolOp):
        prec = _precedence(parsed, style=style)
        return f" {parsed.op} ".join(_operand_text(o, minimum=prec + 1, style=style) for o in parsed.operands)
    if isinstance(parsed, WindowCall):
        return _window_text(parsed, style=style)
    if isinstance(parsed, RelativeGrain):
        return f"{parsed.op}({', '.join(_argument_text(k, style=style) for k in parsed.keys)})"
    if isinstance(parsed, AsOf):
        return f"{AS_OF}({'' if parsed.index is None else parsed.index})"
    if isinstance(parsed, FillKey):
        values = "" if parsed.values is None else f", {_argument_text(parsed.values, style=style)}"
        return f"fill({_argument_text(parsed.key, style=style)}{values})"
    if isinstance(parsed, Filtered):
        operand = _render(parsed.operand, style=style)
        if isinstance(parsed.operand, (AggCall, WindowCall)) or _precedence(parsed.operand, style=style) < _P_ATOM:
            operand = f"({operand})"
        return f"{operand} FILTER (WHERE {_render(parsed.condition, style=style)})"
    return str(parsed)


def _subquery_text(parsed: Any, *, style: _Style) -> str:
    """A subquery form as written, its operands rendered."""
    if isinstance(parsed, Exists):
        return f"EXISTS {parsed.text}"
    if isinstance(parsed, InSubquery):
        operands = ", ".join(_render(o, style=style) for o in parsed.operands)
        left = operands if len(parsed.operands) == 1 else f"({operands})"
        return f"{left} {'NOT IN' if parsed.negated else 'IN'} {parsed.text}"
    if isinstance(parsed, Quantified):
        op = {"==": "=", "!=": "<>"}.get(parsed.op, parsed.op)
        return f"{_render(parsed.left, style=style)} {op} {parsed.quantifier} {parsed.text}"
    return parsed.text


def _window_text(parsed: WindowCall, *, style: _Style) -> str:
    """``function OVER (PARTITION BY … ORDER BY … frame)``, each order item's NULL placement stated."""
    head = _window_head_text(parsed.function, style=style)
    spec: List[str] = []
    if parsed.partition:
        spec.append(("PARTITION BY EXCLUDING " if parsed.excluding else "PARTITION BY ")
                    + ", ".join(_render(v, style=style) for v in parsed.partition))
    if parsed.order:
        spec.append("ORDER BY " + _order_items_text(parsed.order, style=style))
    if parsed.frame is not None:
        spec.append(_frame_text(parsed.frame))
    return f"{head} OVER ({' '.join(spec)})"


def _order_items_text(items: Tuple[OrderItem, ...], *, style: _Style) -> str:
    """``ORDER BY`` items, each one's NULL placement stated."""
    return ", ".join(f"{_render(i.value, style=style)}{' DESC' if i.descending else ''} NULLS {i.nulls.upper()}"
                     for i in items)


def _window_head_text(call: ParsedExpr, *, style: _Style) -> str:
    """The function a window applies, as text."""
    if not isinstance(call, AggCall):
        return _render(call, style=style)
    if call.agg == "percentile":
        p = call.args[0].value if isinstance(call.args[0], NamedArg) else call.args[0]
        head = f"PERCENTILE_CONT({_render(p, style=style)}) WITHIN GROUP (ORDER BY {_render(call.source, style=style)})"
    elif call.agg == "count_distinct":
        head = f"COUNT(DISTINCT {_render(call.source, style=style)})"
    else:
        return _canonical_agg_text(call, style=style)
    return head if call.filter is None else f"{head} FILTER (WHERE {_render(call.filter, style=style)})"


def _frame_text(frame: WindowFrame) -> str:
    def bound(b: Tuple[str, Optional[Decimal]]) -> str:
        kind, offset = b
        return kind.upper() if offset is None else f"{offset} {kind.upper()}"

    if frame.end is None:
        return f"{frame.unit.upper()} {bound(frame.start)}"
    return f"{frame.unit.upper()} BETWEEN {bound(frame.start)} AND {bound(frame.end)}"


def _canonical_agg_text(parsed: AggCall, *, style: _Style) -> str:
    parts = [_argument_text(parsed.source, style=style)]
    parts += [_argument_text(a, style=style) for a in parsed.args]
    parts += [f"{k}={_canonical_kwarg_text(v, style=style)}" for k, v in parsed.kwargs]
    head = "DISTINCT " if parsed.distinct else ""
    order = f" ORDER BY {_order_items_text(parsed.order, style=style)}" if parsed.order else ""
    per = f" PER ({', '.join(_per_key_text(k, style=style) for k in parsed.per)})" if parsed.per else ""
    text = f"{parsed.agg}({head}{', '.join(parts)}{order}{per})"
    if parsed.filter is not None:
        text += f" FILTER (WHERE {_render(parsed.filter, style=style)})"
    return text


def _per_key_text(key: PerKey, *, style: _Style) -> str:
    text = _render(key.key, style=style)
    if not key.fill:
        return text
    source = f" FROM {_render(key.values, style=style)}" if key.values is not None else ""
    return f"{text} WITH FILL{source}"


def _functional_suffix_text(raw: str, *, agg: str) -> str:
    """Rebuild the ``agg`` / ``agg(rest-args)`` suffix of a functional entity
    ref, preserving any extra-arg text verbatim (``last(balance, updated_at)``
    → ``last(updated_at)``)."""
    open_idx = raw.index("(")
    depth = 0
    split_idx = None
    for i in range(open_idx, len(raw)):
        ch = raw[i]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                split_idx = i
                break
        elif ch == "," and depth == 1:
            split_idx = i
            break
    if split_idx is None or raw[split_idx] == ")":
        return agg
    rest = raw[split_idx + 1:].strip()
    if rest.endswith(")"):
        rest = rest[:-1].strip()
    return f"{agg}({rest})"


def split_entity_agg_ref(raw: str) -> Tuple[str, Optional[str]]:
    """``(prefix, agg_suffix)`` of an entity reference: ``sum(orders.amount)`` → ``("orders.amount", "sum")``,
    ``last(balance, updated_at)`` → ``("balance", "last(updated_at)")``; call-free text → ``(raw, None)``.

    Raises ``ValueError`` unless the text is one aggregation over a field or star.
    """
    if "(" not in raw and ":" not in raw:
        return raw, None
    parsed = parse_expr(raw)
    if not isinstance(parsed, AggCall) or parsed.filter is not None or sql_array_agg(parsed) or not isinstance(
        parsed.source, (Ref, DottedRef, StarSource)
    ):
        raise ValueError(
            f"{raw!r} is not a single aggregated field reference; only "
            f"the `agg(field)` form names an entity."
        )
    source = parsed.source
    if isinstance(source, StarSource):
        prefix = "*"
    else:
        prefix = ref_text(source)
    return prefix, _functional_suffix_text(raw, agg=parsed.agg)


def ref_text(node: "Ref | DottedRef") -> str:
    """A bare or dotted ref as text, each name segment spelled as a reference spells it, an unquoted ``*`` kept."""
    if isinstance(node, Ref):
        return spelled_name(node.name)
    return ".".join(p if p == "*" and not node.quoted_at(i) else spelled_name(p) for i, p in enumerate(node.parts))


def metric_text_at_path(expression: str, *, path: Sequence[str]) -> str:
    """``expression`` read from the dataset at the relationship ``path``, as canonical text (``count(*)`` →
    ``count(customers.*)``)."""
    return canonical_metric_text(onto_path(parse_expr(expression), path))


# ---------------------------------------------------------------------------
# Stored colon spans
# ---------------------------------------------------------------------------


def rewrite_colon_spans(text: str, *, units: Optional[frozenset[str]] = None) -> str:
    """``text`` with every colon span written as its functional twin (innermost first), every other byte kept;
    with ``units``, only the spans naming one of those granularities, each a ``date_trunc``.

    Raises ``ValueError`` when ``text`` does not parse.
    """
    if ":" not in text:
        return text
    with _PARSE_LOCK:
        _STATE.reset(text)
        _STATE.spans = []
        try:
            _parse_tree(text)
            spans = _STATE.spans
        finally:
            _STATE.spans = None
    picked = [s for s in spans if units is None or (s.args is None and s.name.casefold() in units)]
    unique = sorted({(s.start, s.end): s for s in picked}.values(), key=lambda s: (s.start, -s.end))
    return _rewritten(text, spans=unique, start=0, end=len(text), units=units or frozenset())


# ---------------------------------------------------------------------------
# Ossie mapping expressions
# ---------------------------------------------------------------------------


class MappingExpression(BaseModel):
    """An Ossie mapping expression: a row-level ``value``, kept only for rows where ``predicate`` holds."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    value: Any
    predicate: Any = None


_WHERE_RE = re.compile(r"(?<![\w.$])where(?![\w$])", re.IGNORECASE)
_ROW_LEVEL_REFUSED = (AggCall, TransformCall, WindowCall, StarSource, Filtered)


def _top_level_where(text: str) -> Optional[re.Match[str]]:
    """The first ``WHERE`` keyword in ``text``'s code outside every parenthesis."""
    depth = 0
    for region in _regions(text):
        if region.kind != "code":
            continue
        cursor = region.start
        for match in _WHERE_RE.finditer(text, region.start, region.end):
            chunk = text[cursor:match.start()]
            depth += chunk.count("(") - chunk.count(")")
            cursor = match.start()
            if depth == 0:
                return match
        chunk = text[cursor:region.end]
        depth += chunk.count("(") - chunk.count(")")
    return None


def _closing_paren(text: str, open_at: int) -> int:
    """The offset of the ``)`` closing the ``(`` at ``open_at``; ``-1`` when unclosed."""
    depth = 0
    for region in _regions(text):
        if region.kind != "code" or region.end <= open_at:
            continue
        for i in range(max(region.start, open_at), region.end):
            depth += (text[i] == "(") - (text[i] == ")")
            if depth == 0:
                return i
    return -1


def _row_level(text: str, *, part: str) -> ParsedExpr:
    parsed = _read(text).parsed  # Ossie text: its legacy spellings are not deprecations
    for node in walk_parsed(parsed):
        if isinstance(node, _ROW_LEVEL_REFUSED):
            kind = "a window" if isinstance(node, WindowCall) else "an aggregate or a transform"
            raise ValueError(f"Mapping expression {part} {text!r} uses {kind}; a mapping expression is row-level.")
    return parsed


def parse_mapping_expression(text: str) -> MappingExpression:
    """Read ``<value>`` or ``<value> WHERE ( <predicate> )``, each a row-level expression; raises ``ValueError``."""
    where = _top_level_where(text)
    if where is None:
        return MappingExpression(value=_row_level(text, part="value"))
    value, rest = text[:where.start()], text[where.end():]
    opening = len(rest) - len(rest.lstrip())
    if not rest.strip().startswith("("):
        raise ValueError(f"Mapping expression {text!r}: the predicate after WHERE is written in parentheses.")
    close = _closing_paren(rest, opening)
    if close < 0:
        raise ValueError(f"Mapping expression {text!r}: the predicate's parenthesis is not closed.")
    if rest[close + 1:].strip():
        raise ValueError(f"Mapping expression {text!r}: nothing may follow the parenthesised predicate.")
    if not value.strip():
        raise ValueError(f"Mapping expression {text!r}: there is no value before WHERE.")
    return MappingExpression(value=_row_level(value, part="value"),
                             predicate=_row_level(rest[opening + 1:close], part="predicate"))


class MappedValue(BaseModel):
    """A mapping expression in canonical text: its ``value`` and ``predicate`` (``None`` without ``WHERE``)."""

    model_config = ConfigDict(frozen=True)

    value: str
    predicate: Optional[str] = None

    def conditions(self) -> List[str]:
        """The Mode-B conditions keeping the rows where the value is mapped: a non-NULL value under the predicate."""
        return [f"({self.value}) IS NOT NULL", *([f"({self.predicate})"] if self.predicate else [])]


def mapped_value(text: str) -> MappedValue:
    """Mapping expression ``text`` in canonical Mode B; raises ``ValueError`` when it does not read."""
    parsed = parse_mapping_expression(text)
    predicate = canonical_metric_text(parsed.predicate) if parsed.predicate is not None else None
    return MappedValue(value=canonical_metric_text(parsed.value), predicate=predicate)


#: The comparison operators of Ossie's plain Layer 1 constraint subset.
_PLAIN_COMPARISONS = frozenset({"==", "!=", "<", "<=", ">", ">=", "in", _NOT_IN})


class RequiresReading(BaseModel):
    """One Ossie ``requires`` entry: ``plain`` (one bare variable, literals, comparisons, AND/OR/NOT, IN; ``tree``
    and ``variable`` set), ``path`` (one dotted path, ``path`` set) or ``other``."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    kind: str
    variable: Optional[str] = None
    path: Tuple[str, ...] = ()
    tree: Any = None


def _plain_node(node: Any) -> bool:
    if isinstance(node, (Ref, Literal, TupleLit, BoolOp)):
        return True
    if isinstance(node, Cmp):
        return node.op in _PLAIN_COMPARISONS
    if isinstance(node, UnaryOp):
        return node.op == "not" or (node.op == "-" and isinstance(node.operand, Literal))
    return False


def read_requires(text: str) -> RequiresReading:
    """Classify an Ossie ``requires`` entry by the forms SLayer checks."""
    try:
        tree = read_formula(text)
    except ValueError:
        return RequiresReading(kind="other")
    if isinstance(tree, DottedRef) and len(tree.parts) == 2:
        return RequiresReading(kind="path", path=tree.parts)
    nodes = list(walk_parsed(tree))
    names = {n.name for n in nodes if isinstance(n, Ref)}
    if len(names) == 1 and all(_plain_node(n) for n in nodes) and not any(
            isinstance(n, Ref) and n.quoted for n in nodes):
        return RequiresReading(kind="plain", variable=next(iter(names)), tree=tree)
    return RequiresReading(kind="other")


def _rewritten(text: str, *, spans: List[_ColonSpan], start: int, end: int, units: frozenset[str]) -> str:
    """``text[start:end]`` with its outermost colon spans replaced by their twins."""
    out: List[str] = []
    cursor = start
    for span in spans:
        if span.start < cursor or span.end > end:
            continue
        args = "" if span.args is None else _rewritten(
            text, spans=spans, start=span.args[0], end=span.args[1], units=units,
        )
        source = text[span.source[0]:span.source[1]]
        out += [text[cursor:span.start], colon_twin(source=source, name=span.name, args=args, units=units)]
        cursor = span.end
    out.append(text[cursor:end])
    return "".join(out)


# ---------------------------------------------------------------------------
# SLayer SQL statements
# ---------------------------------------------------------------------------


class SqlName(_BaseNode):
    """An identifier of a statement: its name, and whether it was double-quoted (then matched exactly)."""

    name: str
    quoted: bool = False


class SqlExpr(_BaseNode):
    """An expression of a statement: its tree, its text (comments dropped, whitespace collapsed), its offset, the
    subqueries it holds (each subquery node of the tree names its query by ``index`` into ``subqueries``), whether
    one pair of parentheses wraps it whole, ``masked``, the text with each subquery form read as ``(NULL)``, and
    ``unbound``, its text before a positional placeholder in it was bound (``None`` when none was)."""

    tree: Any
    text: str
    start: int
    subqueries: Tuple[Any, ...] = ()
    grouped: bool = False
    masked: str = ""
    unbound: Optional[str] = None

    @property
    def outer_text(self) -> str:
        """The text this expression reads outside its subqueries."""
        return self.masked or self.text


class SqlOption(_BaseNode):
    """One ``key = value`` of a ``WITH (…)``; ``value`` is a ``str``, ``int``, ``float``, ``bool``, ``None``, ``list`` or
    ``dict`` (a map), nested."""

    key: SqlName
    value: Any = None
    start: int = 0


class SqlOptions(_BaseNode):
    """A ``WITH (k = v, …)``: item metadata, a query's settings, or an extension entry's."""

    entries: Tuple[SqlOption, ...] = ()
    start: int = 0


class ScalarSubquery(_BaseNode):
    """A parenthesised query read as a value."""

    index: int
    text: str = ""


class Exists(_BaseNode):
    """``EXISTS (query)``."""

    index: int
    text: str = ""


class InSubquery(_BaseNode):
    """``operands [NOT] IN (query)``; several operands are a row value."""

    operands: Tuple[Any, ...]
    index: int
    negated: bool = False
    text: str = ""


class Quantified(_BaseNode):
    """``left <op> ANY | SOME | ALL (query)``; ``op`` is a canonical comparison operator."""

    op: str
    quantifier: str
    left: Any
    index: int
    text: str = ""


SUBQUERY_NODES = (ScalarSubquery, Exists, InSubquery, Quantified)


class SelectItem(_BaseNode):
    """A select-list item: an expression, or a star (``star`` holds its qualifier, ``()`` for a bare ``*``);
    ``metric`` marks ``METRIC(expr)``, ``to_measure`` its deprecated spelling ``expr TO MEASURE AS name``."""

    expr: Optional[SqlExpr] = None
    star: Optional[Tuple[SqlName, ...]] = None
    alias: Optional[SqlName] = None
    metric: bool = False
    to_measure: bool = False
    options: Optional[SqlOptions] = None
    start: int = 0


class ExtendMetric(_BaseNode):
    """``METRIC name [AS expr] [WITH (…)]`` of an ``EXTEND``."""

    name: SqlName
    expr: Optional[SqlExpr] = None
    options: Optional[SqlOptions] = None
    start: int = 0


class ExtendRelationship(_BaseNode):
    """``RELATIONSHIP [name] TO dataset ON (cols) = (cols) [WITH (…)]`` of an ``EXTEND``."""

    name: Optional[SqlName] = None
    to: SqlName
    from_columns: Tuple[SqlName, ...]
    to_columns: Tuple[SqlName, ...]
    options: Optional[SqlOptions] = None
    start: int = 0


class Extend(_BaseNode):
    """``EXTEND dataset (…)`` in a query's ``WITH`` list."""

    dataset: SqlName
    entries: Tuple[ExtendMetric | ExtendRelationship, ...]
    start: int = 0


class TableName(_BaseNode):
    """A relation named in ``FROM``."""

    parts: Tuple[SqlName, ...]
    alias: Optional[SqlName] = None
    start: int = 0


class DerivedTable(_BaseNode):
    """A subquery in ``FROM``."""

    query: Any
    alias: Optional[SqlName] = None
    start: int = 0


class UnnestTable(_BaseNode):
    """``UNNEST(expr, …) [WITH ORDINALITY] [[AS] alias [(column, …)]]`` in ``FROM``."""

    args: Tuple[SqlExpr, ...]
    ordinality: bool = False
    alias: Optional[SqlName] = None
    columns: Tuple[SqlName, ...] = ()
    start: int = 0


class JoinedTable(_BaseNode):
    """Two relations joined: ``kind`` is ``inner``, ``left``, ``right``, ``full`` or ``cross``; its condition is
    ``condition`` (``ON``), ``using`` or ``natural``."""

    kind: str
    left: Any
    right: Any
    condition: Optional[SqlExpr] = None
    using: Tuple[SqlName, ...] = ()
    natural: bool = False
    start: int = 0


class GroupingElement(_BaseNode):
    """One ``GROUP BY`` element: a ``key`` (``expr``), ``()`` (``empty``), a parenthesised ``composite`` of keys, or
    ``ROLLUP`` / ``CUBE`` / ``GROUPING SETS`` over its ``members``; a key ``WITH FILL`` (``fill``) from its own values,
    ``FROM`` the one column of ``fill_from``, or ``FROM`` the field ``fill_field``."""

    kind: str
    expr: Optional[SqlExpr] = None
    members: Tuple["GroupingElement", ...] = ()
    fill: bool = False
    fill_from: Optional["SqlQuery"] = None
    fill_field: Optional[SqlExpr] = None


class GroupBy(_BaseNode):
    """``GROUP BY``: its elements, or ``ALL``."""

    elements: Tuple[GroupingElement, ...] = ()
    all: bool = False
    start: int = 0

    @property
    def plain(self) -> bool:
        """Every element is a key."""
        return all(e.kind == "key" for e in self.elements)

    @property
    def items(self) -> Tuple[SqlExpr, ...]:
        """The keys of a plain ``GROUP BY``."""
        return tuple(e.expr for e in self.elements if e.expr is not None)


class SqlOrderItem(_BaseNode):
    """An ``ORDER BY`` item; ``nulls`` is ``first``, ``last``, ``default``, or ``None`` when not written."""

    expr: SqlExpr
    descending: bool = False
    nulls: Optional[str] = None


class SqlSelect(_BaseNode):
    """One ``SELECT``; ``source`` is ``None`` without ``FROM``."""

    distinct: bool = False
    items: Tuple[SelectItem, ...]
    source: Any = None
    where: Optional[SqlExpr] = None
    group_by: Optional[GroupBy] = None
    having: Optional[SqlExpr] = None
    qualify: Optional[SqlExpr] = None
    start: int = 0


class SetOperation(_BaseNode):
    """``UNION`` / ``INTERSECT`` / ``EXCEPT`` of two query bodies."""

    op: str
    all: bool = False
    left: Any
    right: Any
    start: int = 0


class Cte(_BaseNode):
    name: SqlName
    query: Any


class SqlQuery(_BaseNode):
    """A statement: its CTEs and extensions, its body (``SqlSelect``, ``SetOperation`` or a parenthesised
    ``SqlQuery``), the ordering and row limits of the whole, and its trailing settings."""

    ctes: Tuple[Cte, ...] = ()
    extensions: Tuple[Extend, ...] = ()
    body: Any
    order_by: Tuple[SqlOrderItem, ...] = ()
    #: A row count is a ``Positional`` until its value is bound.
    limit: Optional[int | Positional] = None
    offset: Optional[int | Positional] = None
    settings: Optional[SqlOptions] = None
    start: int = 0


class SqlDescribe(_BaseNode):
    """``DESCRIBE <relation name>``."""

    relation: Tuple[SqlName, ...]


#: Keys of item metadata, and of a query's trailing settings (disjoint, in printing order).
ITEM_OPTION_KEYS = ("label", "date_range", "dimension", "description", "type", "meta")
SETTING_KEYS = ("name", "ontology", "main_time_dimension", "whole_periods_only", "distinct_dimension_values", "to_many_handling",
                "time_zone", "variables", "population_inferred", "native_names")
#: Words that end an expression at its nesting level (``LEFT`` / ``RIGHT`` only when no call follows).
_CLAUSE_WORDS = frozenset({
    "select", "from", "where", "group", "having", "order", "limit", "offset", "union", "intersect", "except", "join",
    "inner", "left", "right", "full", "cross", "natural", "on", "using", "as", "asc", "desc", "nulls", "window", "fetch",
    "with",
})
_WITH_HINT = 'a name with is written in double quotes, "with"'
#: Ends an expression only where a clause can begin: after a complete operand.
_QUALIFY = "qualify"
_VALUE_WORDS = {"true": True, "false": False, "null": None}
_CALLABLE_CLAUSE_WORDS = frozenset({"left", "right"})
_QUERY_START = frozenset({"select", "with"})
_SUBQUERY_SENTINEL = "\ue011"
_QUANTIFIERS = frozenset({"all", "any", "some"})
#: Words a row value may follow; any other word or quoted name before ``(`` calls a function.
_OPERATOR_WORDS = frozenset({"and", "or", "not", "when", "then", "else", "case", "is", "in", "like", "between",
                             *_CLAUSE_WORDS, *_QUANTIFIERS})
_SUBQUERY_MASK = re.compile(r"\('" + _SUBQUERY_SENTINEL + r"\d+'\)")
_AN_ALIAS = "an alias"
_NUMBER_RE = re.compile(r"(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?")
_PLACEHOLDER_TOKEN_RE = re.compile(r"\{\{|\}\}|\{" + _VAR_NAME + r"\}")
_POSITIONAL_TOKEN_RE = re.compile(r"\$\d+|\?")
_DOLLAR_QUOTE_RE = re.compile(r"\$(?:(?a:[A-Za-z_]\w*))?\$")
_SYMBOLS = ("->>", "::", "<=", ">=", "<>", "!=", "==", "||", "->", "**", "//")


class _SubqueryForms:
    """Places each subquery form read in place of a sentinel string at its node of an expression tree."""

    def __init__(self, *, forms: List[Any], texts: List[str], position: int) -> None:
        self.forms = forms
        self.texts = texts
        self.position = position
        self.placed: Set[int] = set()
        self.memo: Dict[int, Any] = {}  # a node ``args`` and ``written_args`` share is rewritten once

    def place(self, tree: Any) -> Any:
        out = self._node(tree)
        if len(self.placed) != len(self.forms):
            raise _StatementSyntax("a subquery where no value is read", self.position)
        return out

    def _sentinel(self, node: Any) -> Optional[int]:
        if isinstance(node, Literal) and isinstance(node.value, str) and node.value.startswith(_SUBQUERY_SENTINEL):
            return int(node.value[len(_SUBQUERY_SENTINEL):])
        return None

    def _node(self, node: Any) -> Any:
        if isinstance(node, (tuple, list)):
            return type(node)(self._node(n) for n in node)
        if not isinstance(node, _BaseNode):
            return node
        if id(node) not in self.memo:
            self.memo[id(node)] = self._placed(node)
        return self.memo[id(node)]

    def _placed(self, node: Any) -> Any:
        number = self._sentinel(node)
        if number is not None:
            return self._standalone(number)
        if isinstance(node, Cmp):
            placed = self._comparison(node)
            if placed is not None:
                return placed
        return node.model_copy(update={f: self._node(getattr(node, f)) for f in type(node).model_fields})

    def _standalone(self, number: int) -> Any:
        form = self.forms[number]
        self.placed.add(number)
        text = self.texts[number]
        if form[0] == "scalar":
            return ScalarSubquery(index=form[1], text=text)
        if form[0] == "exists":
            return Exists(index=form[1], text=text)
        if form[0] == "in":
            _kind, operands, negated, index = form
            return InSubquery(operands=tuple(o.tree for o in operands), index=index, negated=negated, text=text)
        raise _StatementSyntax(f"{text} quantifies no comparison", self.position)

    def _comparison(self, node: Cmp) -> Any:
        right = node.right
        if node.op in _IN_OPS and isinstance(right, TupleLit) and len(right.elements) == 1:
            number = self._sentinel(right.elements[0])
            if number is not None and self.forms[number][0] == "scalar":
                self.placed.add(number)
                return InSubquery(operands=(self._node(node.left),), index=self.forms[number][1],
                                  negated=node.op == _NOT_IN, text=f"{self.texts[number]}")
        number = self._sentinel(right)
        if number is not None and self.forms[number][0] == "quantified":
            _kind, quantifier, index = self.forms[number]
            self.placed.add(number)
            return Quantified(op=node.op, quantifier=quantifier, left=self._node(node.left), index=index,
                              text=self.texts[number])
        return None


class _Token:
    """A lexed statement token: ``word`` (bare identifier or keyword), ``ident`` (double-quoted), ``string``,
    ``number``, ``placeholder``, ``positional`` (``$N`` or ``?``) or ``sym``. A dollar-quoted body
    (``$tag$ … $tag$``) is a ``string`` whose ``raw`` is the quoted literal it means."""

    __slots__ = ("kind", "raw", "start", "end", "number")

    def __init__(self, kind: str, raw: str, start: int, end: int) -> None:
        self.kind = kind
        self.raw = raw
        self.start = start
        self.end = end
        #: A ``positional`` token's placeholder number.
        self.number = 0

    def written(self) -> str:
        """The token as an expression reads it: a positional placeholder as its ``$N``."""
        return f"${self.number}" if self.kind == "positional" else self.raw

    def word(self) -> Optional[str]:
        """The keyword this bare word may be, lower-cased; ``None`` for anything else."""
        return self.raw.lower() if self.kind == "word" and self.raw.isascii() else None


class _StatementSyntax(Exception):
    def __init__(self, detail: str, position: int, *, relation_word: Optional[str] = None,
                 suggestion: Optional[str] = None) -> None:
        super().__init__(detail)
        self.detail = detail
        self.position = position
        #: The keyword written where a relation name stands.
        self.relation_word = relation_word
        self.suggestion = suggestion


def _statement_tokens(text: str) -> List[_Token]:
    out: List[_Token] = []
    i, n = 0, len(text)
    while i < n:
        token, i = _statement_token(text, i)
        if token is not None:
            out.append(token)
    _number_positionals(out)
    return out


#: The highest placeholder number a statement holds: PostgreSQL's limit.
MAX_POSITIONALS = 65535


def _number_positionals(tokens: List[_Token]) -> None:
    """Number each positional placeholder: ``$N`` by its ``N``, ``?`` by its order in the text."""
    style, ordinal = "", 0
    for token in tokens:
        if token.kind != "positional":
            continue
        if style and token.raw[0] != style:
            raise _StatementSyntax("a statement writes its placeholders as $N or as ?, not both", token.start)
        style = token.raw[0]
        ordinal += 1
        digits = token.raw[1:].lstrip("0")
        if len(digits) > len(str(MAX_POSITIONALS)):  # before int(): it refuses a number of thousands of digits
            raise _StatementSyntax(f"placeholders are numbered up to ${MAX_POSITIONALS}", token.start)
        token.number = ordinal if style == "?" else int(digits or "0")
        if token.number < 1:
            raise _StatementSyntax("placeholders are numbered from $1", token.start)
        if token.number > MAX_POSITIONALS:
            raise _StatementSyntax(f"placeholders are numbered up to ${MAX_POSITIONALS}", token.start)


def _statement_token(text: str, i: int) -> Tuple[Optional[_Token], int]:
    """The token at ``i`` (``None`` for whitespace or a comment) and the offset past it."""
    if text[i].isspace():
        return None, i + 1
    try:
        span = _span_end(text, i)
    except _Problem as problem:
        raise _StatementSyntax(problem.detail, i) from None
    if span is not None:
        kind, end = span
        if kind == "comment":
            return None, end
        if end - i < 2 or text[end - 1] != text[i]:
            raise _StatementSyntax("an unterminated quote", i)
        return _Token(kind, text[i:end], i, end), end
    opened = _DOLLAR_QUOTE_RE.match(text, i)
    if opened is not None:
        close = text.find(opened.group(0), opened.end())
        if close < 0:
            raise _StatementSyntax("an unterminated dollar-quoted string", i)
        body = text[opened.end():close].replace("'", "''")
        return _Token("string", f"'{body}'", i, close + len(opened.group(0))), close + len(opened.group(0))
    for kind, pattern in (("word", _RUN_RE), ("number", _NUMBER_RE), ("placeholder", _PLACEHOLDER_TOKEN_RE),
                          ("positional", _POSITIONAL_TOKEN_RE)):
        match = pattern.match(text, i)
        if match is not None:
            return _Token(kind, match.group(0), i, match.end()), match.end()
    symbol = next((sym for sym in _SYMBOLS if text.startswith(sym, i)), text[i])
    return _Token("sym", symbol, i, i + len(symbol)), i + len(symbol)


def _statement_expr_tree(text: str, *, start: int) -> Any:
    """``text``, one expression of a statement at offset ``start``, read by the expression grammar."""
    with _PARSE_LOCK:
        _STATE.statement = _STATE.statement_spellings = True
        try:
            reading = _reading(text)
        except SlayerError:
            raise
        except ValueError as exc:
            raise _StatementSyntax(str(exc), start) from None
        finally:
            _STATE.statement = _STATE.statement_spellings = False
    return reading.parsed


def statement_expression_reading(text: str) -> _Reading:
    """``text``, an expression of a statement as written, read with the spellings only a statement reads: its tree,
    deprecated spellings, calls and rewritten spellings. Raises ``ValueError`` when it does not parse."""
    with _PARSE_LOCK:
        _STATE.statement_spellings = True
        try:
            return _reading(_bound_strings(text))
        finally:
            _STATE.statement_spellings = False


class _StatementParser:
    """Recursive descent over a statement's tokens; each expression's tokens are read by the expression grammar."""

    def __init__(self, text: str, tokens: List[_Token]) -> None:
        self.text = text
        self.tokens = tokens
        self.pos = 0

    # ---- token access ------------------------------------------------------------
    def peek(self, ahead: int = 0) -> Optional[_Token]:
        i = self.pos + ahead
        return self.tokens[i] if i < len(self.tokens) else None

    def here(self) -> int:
        token = self.peek()
        return token.start if token is not None else len(self.text)

    def fail(self, detail: str, *, relation: bool = False) -> _StatementSyntax:
        """``relation``: a relation name stands here, so a keyword found is the error's ``relation_word``."""
        token = self.peek()
        found = f"'{token.raw}'" if token is not None else "the end of the text"
        word = token.raw if relation and token is not None and token.kind == "word" else None
        return _StatementSyntax(f"{detail}, found {found}", self.here(), relation_word=word)

    def at(self, *words: str, ahead: int = 0) -> bool:
        token = self.peek(ahead)
        return token is not None and token.word() in words

    def at_sym(self, symbol: str, ahead: int = 0) -> bool:
        token = self.peek(ahead)
        return token is not None and token.kind == "sym" and token.raw == symbol

    def take(self, *words: str) -> bool:
        if self.at(*words):
            self.pos += 1
            return True
        return False

    def expect(self, *words: str) -> _Token:
        if not self.at(*words):
            raise self.fail(f"expected {' or '.join(w.upper() for w in words)}")
        self.pos += 1
        return self.tokens[self.pos - 1]

    def expect_sym(self, symbol: str) -> None:
        if not self.at_sym(symbol):
            raise self.fail(f"expected '{symbol}'")
        self.pos += 1

    def is_clause_word(self, i: int) -> bool:
        word = self.tokens[i].word()
        if word not in _CLAUSE_WORDS:
            return False
        following = self.tokens[i + 1] if i + 1 < len(self.tokens) else None
        return not (word in _CALLABLE_CLAUSE_WORDS and following is not None and following.raw == "(")

    def name(self, what: str, *, relation: bool = False, keywords: bool = False) -> SqlName:
        """A name; with ``keywords``, any keyword but ``with`` is one too."""
        token = self.peek()
        refused = self.at("with") if keywords else token is not None and token.kind == "word" and self.is_clause_word(self.pos)
        if token is None or token.kind not in ("word", "ident") or refused:
            raise self.fail(f"expected {what}" + (f"; {_WITH_HINT}" if self.at("with") else ""), relation=relation)
        self.pos += 1
        if token.kind == "ident":
            return SqlName(name=token.raw[1:-1].replace('""', '"'), quoted=True)
        return SqlName(name=unicodedata.normalize("NFKC", token.raw))

    def alias(self) -> Optional[SqlName]:
        if self.take("as"):
            return self.name(_AN_ALIAS, keywords=True)
        token = self.peek()
        if token is not None and (token.kind == "ident" or (
                token.kind == "word" and not self.is_clause_word(self.pos) and token.word() != _QUALIFY)):
            return self.name(_AN_ALIAS)
        return None

    def matching(self, i: int) -> int:
        """The index of the ``)`` closing the ``(`` at token ``i``."""
        depth = 0
        for j in range(i, len(self.tokens)):
            raw = self.tokens[j].raw if self.tokens[j].kind == "sym" else ""
            depth += (raw == "(") - (raw == ")")
            if depth == 0:
                return j
        raise _StatementSyntax("an unclosed '('", self.tokens[i].start)

    # ---- queries -------------------------------------------------------------------
    def query(self) -> SqlQuery:
        start = self.here()
        ctes, extensions = self.with_list() if self.at("with") else ([], [])
        body = self.set_body()
        order = self.order_by() if self.at("order") else ()
        limit, offset = self.row_limits()
        settings = self.trailing_settings()
        query = SqlQuery(ctes=tuple(ctes), extensions=tuple(extensions), body=body, order_by=order, limit=limit,
                         offset=offset, settings=settings, start=start)
        return _settings_by_keys(query)

    def with_list(self) -> Tuple[List[Cte], List[Extend]]:
        """A query's ``WITH`` list: its CTEs and its ``EXTEND`` entries."""
        if self.at_sym("(", ahead=1):
            raise _StatementSyntax("a WITH (…) of settings follows its query", self.here())
        self.pos += 1
        ctes: List[Cte] = []
        extensions: List[Extend] = []
        while True:
            if self.at("extend") and not self.at("as", ahead=1):
                extensions.append(self.extend())
            else:
                name = self.name("a CTE name")
                self.expect("as")
                ctes.append(Cte(name=name, query=self.parenthesised_query()))
            if not self.at_sym(","):
                return ctes, extensions
            self.pos += 1

    def trailing_settings(self) -> Optional[SqlOptions]:
        """The query's one ``WITH (…)`` of settings, which ends it."""
        settings = self.options() if self.at("with") else None
        if settings is not None and self.peek() is not None and not self.at_sym(")"):
            if self.at("with"):
                raise self.fail("a query takes one WITH (…) of settings")
            raise _StatementSyntax("a WITH (…) of settings ends its query", settings.start)
        return settings

    def parenthesised_query(self) -> SqlQuery:
        self.expect_sym("(")
        inner = self.query()
        self.expect_sym(")")
        return inner

    def set_body(self) -> Any:
        """``UNION`` / ``EXCEPT`` over ``INTERSECT`` terms, each associating to the left."""
        left = self.intersect_term()
        while self.at("union", "except"):
            start, op, every = self.set_operator()
            left = SetOperation(op=op, all=every, left=left, right=self.intersect_term(), start=start)
        return left

    def intersect_term(self) -> Any:
        left = self.query_term()
        while self.at("intersect"):
            start, op, every = self.set_operator()
            left = SetOperation(op=op, all=every, left=left, right=self.query_term(), start=start)
        return left

    def set_operator(self) -> Tuple[int, str, bool]:
        start = self.here()
        op = self.tokens[self.pos].raw.upper()
        self.pos += 1
        every = self.take("all")
        if not every:
            self.take("distinct")
        return start, op, every

    def query_term(self) -> Any:
        if self.at_sym("(") and (self.at(*_QUERY_START, ahead=1) or self.at_sym("(", ahead=1)):
            return self.parenthesised_query()
        return self.select()

    def select(self) -> SqlSelect:
        start = self.expect("select").start
        distinct = self.take("distinct")
        if not distinct:
            self.take("all")
        items = [self.select_item()]
        while self.at_sym(","):
            self.pos += 1
            items.append(self.select_item())
        source = self.from_clause() if self.take("from") else None
        where = self.expression("a WHERE condition") if self.take("where") else None
        group_by = self.group_by() if self.at("group") else None
        having = self.expression("a HAVING condition") if self.take("having") else None
        qualify = self.expression("a QUALIFY condition") if self.take(_QUALIFY) else None
        return SqlSelect(distinct=distinct, items=tuple(items), source=source, where=where, group_by=group_by,
                         having=having, qualify=qualify, start=start)

    def select_item(self) -> SelectItem:
        start = self.here()
        star: Optional[Tuple[SqlName, ...]] = None
        if self.at_sym("*"):
            self.pos += 1
            star = ()
        else:
            star = self.star_qualifier()
        if star is not None:
            if self.at("with"):
                raise self.fail("a star takes no WITH (…)")
            return SelectItem(star=star, start=start)
        if self.at("metric") and self.at_sym("(", ahead=1) and self.metric_item_ends(self.matching(self.pos + 1) + 1):
            close = self.matching(self.pos + 1)
            expr = self.read_span(self.pos + 2, close)
            self.pos = close + 1
            return SelectItem(expr=expr, alias=self.alias(), metric=True, start=start)
        expr, implicit = self.expression_with_alias("a select item")
        if self.at("to") and self.at("measure", ahead=1):
            self.pos += 2
            self.expect("as")
            return SelectItem(expr=expr, alias=self.name("a measure name"), to_measure=True, start=start)
        alias = implicit or self.alias()
        options = self.options() if self.at("with") else None
        return SelectItem(expr=expr, alias=alias, options=options, start=start)

    def metric_item_ends(self, i: int) -> bool:
        """Whether a select item may end at token ``i``: an alias, ``,`` or a clause follows."""
        if i >= len(self.tokens):
            return True
        token = self.tokens[i]
        if token.kind == "sym":
            return token.raw in (",", ")")
        return token.kind in ("word", "ident")

    def star_qualifier(self) -> Optional[Tuple[SqlName, ...]]:
        """``q.*``'s qualifier when one starts here (consumed), else ``None``."""
        i, parts = self.pos, []
        while i + 1 < len(self.tokens) and self.tokens[i].kind in ("word", "ident") and self.tokens[i + 1].raw == ".":
            parts.append(i)
            i += 2
            if i < len(self.tokens) and self.tokens[i].raw == "*" and self.tokens[i].kind == "sym":
                names = []
                for j in parts:
                    self.pos = j
                    names.append(self.name("a qualifier"))
                self.pos = i + 1
                return tuple(names)
        return None

    # ---- FROM ----------------------------------------------------------------------
    def from_clause(self) -> Any:
        left = self.table_primary()
        while True:
            start = self.here()
            if self.at_sym(","):
                self.pos += 1
                left = JoinedTable(kind="cross", left=left, right=self.table_primary(), start=start)
                continue
            natural = self.take("natural")
            kind = self.join_kind()
            if kind is None:
                if natural:
                    raise self.fail("expected JOIN after NATURAL")
                return left
            right = self.table_primary()
            left = self.join_condition(kind=kind, natural=natural, left=left, right=right, start=start)

    def join_condition(self, *, kind: str, natural: bool, left: Any, right: Any, start: int) -> JoinedTable:
        """A join's condition: ``ON``, ``USING (…)``, none for ``NATURAL`` or ``CROSS``."""
        if natural or kind == "cross":
            if self.at("on", "using"):
                raise self.fail(f"a {'NATURAL' if natural else 'CROSS'} JOIN takes no condition")
            return JoinedTable(kind=kind, left=left, right=right, natural=natural, start=start)
        if self.take("on"):
            return JoinedTable(kind=kind, left=left, right=right, condition=self.expression("a join condition"),
                               start=start)
        if not self.take("using"):
            raise self.fail("expected ON or USING after a join")
        self.expect_sym("(")
        names = [self.name("a join column")]
        while self.at_sym(","):
            self.pos += 1
            names.append(self.name("a join column"))
        self.expect_sym(")")
        return JoinedTable(kind=kind, left=left, right=right, using=tuple(names), start=start)

    def join_kind(self) -> Optional[str]:
        if self.take("join"):
            return "inner"
        for kind in ("inner", "left", "right", "full", "cross"):
            if self.at(kind) and self.is_clause_word(self.pos):
                self.pos += 1
                if kind in ("left", "right", "full"):
                    self.take("outer")
                self.expect("join")
                return kind
        return None

    def table_primary(self) -> Any:
        start = self.here()
        if self.at_sym("(") and not self.at("select", "with", ahead=1) and not self.at_sym("(", ahead=1):
            self.pos += 1
            joined = self.from_clause()
            self.expect_sym(")")
            return joined
        if self.at_sym("("):
            query = self.parenthesised_query()
            return DerivedTable(query=query, alias=self.alias(), start=start)
        if self.at("unnest") and self.at_sym("(", ahead=1):
            return self.unnest(start)
        parts = [self.name("a relation", relation=True)]
        while self.at_sym("."):
            self.pos += 1
            parts.append(self.name("a relation", relation=True))
        if self.at_sym("("):
            raise self.relation_arguments()
        return TableName(parts=tuple(parts), alias=self.alias(), start=start)

    def relation_arguments(self) -> _StatementSyntax:
        """The refusal of the ``(`` here, after a relation name: its fix is the variables setting, carrying the
        arguments when they are ``name = literal`` pairs."""
        opened = self.tokens[self.pos]
        close = self.matching(self.pos)
        pairs = self.literal_pairs(first=self.pos + 1, end=close)
        # From the first argument token to the last: a trailing comment would swallow the fix's parentheses.
        shown = (self.text[self.tokens[self.pos + 1].start:self.tokens[close - 1].end] if pairs
                 else "<name> = <value>, …")
        return _StatementSyntax(
            detail="a relation takes no arguments", position=opened.start,
            suggestion=f"Pass a saved query's variables in the statement's trailing setting: "
                       f"WITH (variables = ({shown})).")

    def literal_pairs(self, *, first: int, end: int) -> bool:
        """Whether tokens ``first`` to ``end`` are ``name = literal`` pairs, comma-separated."""
        i = first
        while i < end:
            after = self.literal_pair(at=i, end=end)
            if after is None:
                return False
            if after == end:
                return True
            if self.tokens[after].kind != "sym" or self.tokens[after].raw != ",":
                return False
            i = after + 1
        return False

    def literal_pair(self, *, at: int, end: int) -> Optional[int]:
        """The index after the ``name = literal`` pair at token ``at``, before ``end``; else ``None``."""
        def sym(*, index: int, raw: str) -> bool:
            return index < end and self.tokens[index].kind == "sym" and self.tokens[index].raw == raw

        if self.tokens[at].kind not in ("word", "ident") or not sym(index=at + 1, raw="="):
            return None
        signed = sym(index=at + 2, raw="-")
        at += 3 if signed else 2
        if at >= end:
            return None
        value = self.tokens[at]
        literal = value.kind == "number" or not signed and (value.kind == "string" or value.word() in _VALUE_WORDS)
        return at + 1 if literal else None

    def unnest(self, start: int) -> UnnestTable:
        """``UNNEST(expr, …) [WITH ORDINALITY] [[AS] alias [(column, …)]]``."""
        self.pos += 1
        close = self.matching(self.pos)
        args, begin, depth = [], self.pos + 1, 0
        for i in range(self.pos + 1, close + 1):
            raw = self.tokens[i].raw if self.tokens[i].kind == "sym" else ""
            depth += (raw in ("(", "[")) - (raw in (")", "]"))
            if i == close or (depth == 0 and raw == ","):
                if i == begin:
                    self.pos = i
                    raise self.fail("expected an UNNEST argument")
                args.append(self.read_span(begin, i))
                begin = i + 1
        self.pos = close + 1
        ordinality = self.at("with") and self.at("ordinality", ahead=1)
        if ordinality:
            self.pos += 2
        alias = self.alias()
        columns = self.name_list() if alias is not None and self.at_sym("(") else ()
        return UnnestTable(args=tuple(args), ordinality=ordinality, alias=alias, columns=columns, start=start)

    # ---- GROUP BY, ORDER BY, LIMIT -----------------------------------------------
    def group_by(self) -> GroupBy:
        start = self.expect("group").start
        self.expect("by")
        if self.take("all"):
            return GroupBy(all=True, start=start)
        return GroupBy(elements=self.grouping_elements(), start=start)

    def grouping_elements(self) -> Tuple[GroupingElement, ...]:
        elements = [self.grouping_element()]
        while self.at_sym(","):
            self.pos += 1
            elements.append(self.grouping_element())
        return tuple(elements)

    def grouping_element(self) -> GroupingElement:
        if self.at("rollup", "cube") and self.at_sym("(", ahead=1):
            kind = self.tokens[self.pos].raw.upper()
            self.pos += 1
            return GroupingElement(kind=kind, members=self.grouping_list())
        if self.at("grouping") and self.at("sets", ahead=1):
            self.pos += 2
            return GroupingElement(kind="GROUPING SETS", members=self.grouping_list())
        if self.at_sym("(") and self.at_sym(")", ahead=1):
            self.pos += 2
            return GroupingElement(kind="empty")
        if self.at_sym("(") and self.composite_follows(self.matching(self.pos)):
            return GroupingElement(kind="composite", members=self.grouping_list())
        start = self.here()
        star = self.star_qualifier()
        if star:
            text = ".".join(sql_name_text(n.name, quoted=n.quoted) for n in star) + ".*"
            tree = DottedRef(parts=(*(n.name for n in star), "*"), quoted=any(n.quoted for n in star),
                             quoted_parts=(*(n.quoted for n in star), False))
            return GroupingElement(kind="key", expr=SqlExpr(tree=tree, text=text, start=start))
        key = GroupingElement(kind="key", expr=self.expression("a grouping key"))
        if not self.at("with") or self.at_sym("(", ahead=1):
            return key
        return self.filled_key(key)

    def filled_key(self, key: GroupingElement) -> GroupingElement:
        """``key`` read with its ``WITH FILL [FROM (<query>) | FROM <field>]``, the ``WITH`` here."""
        if not self.at("fill", ahead=1):
            raise self.fail(_GROUP_FILL_FORM)
        self.pos += 2
        if not self.take("from"):
            return key.model_copy(update={"fill": True})
        if self.query_word():
            raise self.fail(_GROUP_FILL_FORM)
        if self.fill_query_follows():
            return key.model_copy(update={"fill": True, "fill_from": self.parenthesised_query()})
        return key.model_copy(update={"fill": True, "fill_field": self.expression("a fill field")})

    def fill_query_follows(self) -> bool:
        """Whether the parentheses here open a fill query: the first word past them is ``SELECT`` or ``WITH``."""
        ahead = 0
        while self.at_sym("(", ahead=ahead):
            ahead += 1
        return ahead > 0 and self.query_word(ahead=ahead)

    def query_word(self, *, ahead: int = 0) -> bool:
        """Whether the token ``ahead`` is ``SELECT`` or ``WITH`` heading no dotted name."""
        return self.at(*_QUERY_START, ahead=ahead) and not self.at_sym(".", ahead=ahead + 1)

    def grouping_list(self) -> Tuple[GroupingElement, ...]:
        self.expect_sym("(")
        members = self.grouping_elements()
        self.expect_sym(")")
        return members

    def composite_follows(self, close: int) -> bool:
        """Whether the ``(`` here, closed at ``close``, is a composite element rather than an expression: no operator
        follows it and it holds no query."""
        if self.at(*_QUERY_START, ahead=1):
            return False
        after = self.tokens[close + 1] if close + 1 < len(self.tokens) else None
        return after is None or (after.kind == "sym" and after.raw in (",", ")")) or (
            after.kind == "word" and self.ends_expression(close + 1))

    def order_by(self) -> Tuple[SqlOrderItem, ...]:
        self.expect("order")
        self.expect("by")
        items: List[SqlOrderItem] = []
        while True:
            expr = self.expression("an ordering key")
            descending = self.take("desc")
            if not descending:
                self.take("asc")
            nulls = None
            if self.take("nulls"):
                nulls = self.expect("first", "last", "default").raw.lower()
            items.append(SqlOrderItem(expr=expr, descending=descending, nulls=nulls))
            if not self.at_sym(","):
                return tuple(items)
            self.pos += 1

    def row_limits(self) -> Tuple[Optional[int | Positional], Optional[int | Positional]]:
        """``LIMIT`` then ``OFFSET``, or ``OFFSET`` then ``LIMIT`` or ``FETCH``, or ``FETCH`` alone."""
        limit = offset = None
        limited = self.at("limit")
        if limited:
            limit = self.limit()
        if self.take("offset"):
            offset = self.count("OFFSET")
            self.take("row", "rows")
            if not limited and self.at("limit"):
                limited, limit = True, self.limit()
        if self.at("fetch"):
            if limited:
                raise self.fail("a query takes one row limit, LIMIT or FETCH")
            self.pos += 1
            self.expect("first", "next")
            limit = 1 if self.at("row", "rows") else self.count("FETCH")
            self.expect("row", "rows")
            self.expect("only")
        return limit, offset

    def limit(self) -> Optional[int | Positional]:
        self.expect("limit")
        return None if self.take("all") else self.count("LIMIT")

    def count(self, clause: str) -> int | Positional:
        token = self.peek()
        if token is not None and token.kind == "positional":
            self.pos += 1
            return Positional(number=token.number)
        if token is None or token.kind != "number" or not token.raw.isdigit():
            raise self.fail(f"{clause} takes a whole number")
        self.pos += 1
        return int(token.raw)

    # ---- extensions --------------------------------------------------------------
    def extend(self) -> Extend:
        start = self.expect("extend").start
        dataset = self.name("a dataset")
        self.expect_sym("(")
        mark = self.pos
        entries = [self.extend_entry()]
        while self.at_sym(","):
            self.pos += 1
            entries.append(self.extend_entry())
        self.expect_sym(")")
        held = next((t for t in self.tokens[mark:self.pos] if t.kind == "positional"), None)
        if held is not None:
            raise _StatementSyntax("a placeholder is not read in WITH EXTEND", held.start)
        return Extend(dataset=dataset, entries=tuple(entries), start=start)

    def extend_entry(self) -> ExtendMetric | ExtendRelationship:
        start = self.here()
        if self.take("metric"):
            name = self.name("a metric name")
            expr = self.expression("a metric expression") if self.take("as") else None
            options = self.options() if self.at("with") else None
            return ExtendMetric(name=name, expr=expr, options=options, start=start)
        if self.take("relationship"):
            name = None if self.at("to") else self.name("a relationship name")
            self.expect("to")
            to = self.name("a dataset")
            self.expect("on")
            from_columns = self.name_list()
            self.expect_sym("=")
            to_columns = self.name_list()
            options = self.options() if self.at("with") else None
            return ExtendRelationship(name=name, to=to, from_columns=from_columns, to_columns=to_columns,
                                      options=options, start=start)
        raise self.fail("expected METRIC or RELATIONSHIP")

    def name_list(self) -> Tuple[SqlName, ...]:
        self.expect_sym("(")
        names = [self.name("a column")]
        while self.at_sym(","):
            self.pos += 1
            names.append(self.name("a column"))
        self.expect_sym(")")
        return tuple(names)

    def options(self) -> SqlOptions:
        start = self.expect("with").start
        if not self.at_sym("("):
            raise self.fail(f"expected '(' after WITH; {_WITH_HINT}")
        self.pos += 1
        entries: List[SqlOption] = []
        if not self.at_sym(")"):
            entries.append(self.option())
            while self.at_sym(","):
                self.pos += 1
                entries.append(self.option())
        self.expect_sym(")")
        return SqlOptions(entries=tuple(entries), start=start)

    def option(self) -> SqlOption:
        start = self.here()
        key = self.name("a key")
        self.expect_sym("=")
        return SqlOption(key=key, value=self.value(), start=start)

    def value(self) -> Any:
        """A literal, a list ``[…]`` or a map ``(k = v, …)``."""
        token = self.peek()
        if token is None:
            raise self.fail("expected a value")
        if token.kind == "string":
            self.pos += 1
            return token.raw[1:-1].replace("''", "'")
        number = self.number_value()
        if number is not None:
            return number
        if token.word() in _VALUE_WORDS:
            self.pos += 1
            return _VALUE_WORDS[token.word() or ""]
        if self.at_sym("["):
            return self.list_value()
        if self.at_sym("("):
            return self.map_value()
        raise self.fail("expected a value: a string, a number, TRUE, FALSE, NULL, a list [...] or a map (k = v, ...)")

    def number_value(self) -> Optional[int | float]:
        """A number, signed or not, when one starts here (consumed): a float when written with a point or exponent."""
        token = self.peek()
        negative = token is not None and token.kind == "sym" and token.raw == "-"
        number = self.peek(1) if negative else token
        if number is None or number.kind != "number":
            return None
        self.pos += 2 if negative else 1
        value: int | float = float(number.raw) if any(c in number.raw for c in ".eE") else int(number.raw)
        if isinstance(value, float) and not math.isfinite(value):
            self.pos -= 2 if negative else 1
            raise self.fail(f"the number {number.raw} is too large to read")
        return -value if negative else value

    def list_value(self) -> List[Any]:
        self.expect_sym("[")
        items: List[Any] = []
        if not self.at_sym("]"):
            items.append(self.value())
            while self.at_sym(","):
                self.pos += 1
                items.append(self.value())
        self.expect_sym("]")
        return items

    def map_value(self) -> Dict[str, Any]:
        self.expect_sym("(")
        out: Dict[str, Any] = {}
        if not self.at_sym(")"):
            while True:
                at = self.here()
                key = self.name("a key").name
                if key in out:
                    raise _StatementSyntax(f"the key {key!r} is repeated", at)
                self.expect_sym("=")
                out[key] = self.value()
                if not self.at_sym(","):
                    break
                self.pos += 1
        self.expect_sym(")")
        return out

    # ---- expressions -------------------------------------------------------------
    def span_end(self) -> int:
        """The index past the expression starting here: up to a clause word, ``,``, ``)`` or ``;`` at its level."""
        depth, i = 0, self.pos
        while i < len(self.tokens):
            token = self.tokens[i]
            if token.kind == "sym" and token.raw == "(":
                depth += 1
            elif token.kind == "sym" and token.raw == ")":
                if depth == 0:
                    break
                depth -= 1
            elif depth == 0 and token.kind == "sym" and token.raw in (",", ";"):
                break
            elif depth == 0 and token.kind == "word" and self.ends_expression(i):
                break
            i += 1
        return i

    def ends_expression(self, i: int) -> bool:
        word = self.tokens[i].word()
        if self.qualified_segment(i):
            return False
        if word == "to":
            return i + 1 < len(self.tokens) and self.tokens[i + 1].word() == "measure"
        if word == "from":  # ``x IS [NOT] DISTINCT FROM y``
            return not (i >= 2 and self.tokens[i - 1].word() == "distinct" and self.tokens[i - 2].word() in ("is", "not"))
        if word == "group" and i >= 1 and self.tokens[i - 1].word() == "within" and i + 1 < len(self.tokens) \
                and self.tokens[i + 1].raw == "(":  # ``F(p) WITHIN GROUP (ORDER BY x)``
            return False
        if word == "with" and i >= 1 and self.tokens[i - 1].word() == "timestamp" and i + 1 < len(self.tokens) \
                and self.tokens[i + 1].word() == "time":  # ``timestamp with time zone '…'``
            return False
        if word == _QUALIFY:
            return i > self.pos and self.ends_operand(i - 1)
        return self.is_clause_word(i)

    def ends_operand(self, i: int) -> bool:
        """Whether token ``i`` may end a complete expression: a clause may begin after it."""
        token = self.tokens[i]
        if token.kind == "sym":
            return token.raw == ")"
        return token.kind != "word" or token.word() not in _OPERATOR_WORDS

    def qualified_segment(self, i: int) -> bool:
        """Whether word ``i`` is a segment of a dotted name (``e.order``, ``order.x``)."""
        def dot(j: int) -> bool:
            return 0 <= j < len(self.tokens) and self.tokens[j].kind == "sym" and self.tokens[j].raw == "."
        return dot(i - 1) or dot(i + 1)

    def expression(self, what: str) -> SqlExpr:
        end = self.span_end()
        if end == self.pos:
            raise self.fail(f"expected {what}")
        expr = self.read_span(self.pos, end)
        self.pos = end
        return expr

    def expression_with_alias(self, what: str) -> Tuple[SqlExpr, Optional[SqlName]]:
        """An expression, and an alias written without ``AS`` after it."""
        end = self.span_end()
        if end == self.pos:
            raise self.fail(f"expected {what}")
        try:
            expr = self.read_span(self.pos, end)
        except _StatementSyntax:
            last = self.tokens[end - 1]
            if end - self.pos < 2 or last.kind not in ("word", "ident"):
                raise
            expr = self.read_span(self.pos, end - 1)
            self.pos = end - 1
            return expr, self.name(_AN_ALIAS)
        self.pos = end
        return expr, None

    def opens_query(self, i: int, end: int) -> bool:
        """Whether token ``i`` (before ``end``) is a ``(`` opening a query: ``SELECT`` or ``WITH`` not heading a dotted
        name."""
        token = self.tokens[i]
        dotted = i + 2 < end and self.tokens[i + 2].kind == "sym" and self.tokens[i + 2].raw == "."
        return (token.kind == "sym" and token.raw == "(" and i + 1 < end and self.tokens[i + 1].word() in _QUERY_START
                and not dotted)

    def query_at(self, i: int) -> Tuple[SqlQuery, int]:
        """The query in the parentheses opening at token ``i``, and the index past them."""
        close = self.matching(i)
        return _StatementParser(self.text, self.tokens[i + 1:close]).whole(), close + 1

    def written(self, first: int, stop: int) -> str:
        """The text of tokens ``first`` to ``stop`` (exclusive) as written, each placeholder as its ``$N``."""
        out, at = [], self.tokens[first].start
        for token in self.tokens[first:stop]:
            if token.written() != self.text[token.start:token.end]:  # a placeholder, a dollar-quoted string
                out += [self.text[at:token.start], token.written()]
                at = token.end
        return "".join(out) + self.text[at:self.tokens[stop - 1].end]

    def calls(self, i: int) -> bool:
        """The ``(`` at token ``i`` opens a function call's arguments."""
        before = self.tokens[i - 1] if i > 0 else None
        return before is not None and (before.kind == "ident" or (
            before.kind == "word" and before.word() not in _OPERATOR_WORDS))

    def row_in(self, i: int, end: int) -> Optional[Tuple[List[Tuple[int, int]], bool, int]]:
        """A row value ``(a, b, …) [NOT] IN (query)`` opening at token ``i``: its operand spans, negation and the
        index of the query's ``(``; ``None`` when none opens there."""
        token = self.tokens[i]
        if not (token.kind == "sym" and token.raw == "(") or self.opens_query(i, end) or self.calls(i):
            return None
        close = self.matching(i)
        if close >= end:
            return None
        j = close + 1
        negated = j < end and self.tokens[j].word() == "not"
        j += negated
        if not (j < end and self.tokens[j].word() == "in" and self.opens_query(j + 1, end)):
            return None
        spans, depth, begin = [], 0, i + 1
        for k in range(i + 1, close):
            raw = self.tokens[k].raw if self.tokens[k].kind == "sym" else ""
            depth += (raw == "(") - (raw == ")")
            if depth == 0 and raw == ",":
                spans.append((begin, k))
                begin = k + 1
        spans.append((begin, close))
        return (spans, negated, j + 1) if len(spans) > 1 else None

    def refuse_empty_per(self, i: int, *, first: int, end: int) -> None:
        """``PER ()`` at token ``i``: a syntax error at ``PER``."""
        token = self.tokens[i]
        if token.word() == "per" and i > first and self.ends_operand(i - 1) and i + 2 < end \
                and self.tokens[i + 1].raw == "(" and self.tokens[i + 2].raw == ")":
            raise _StatementSyntax("PER needs a key", token.start)

    def read_span(self, first: int, end: int) -> SqlExpr:
        """Tokens ``first`` to ``end`` as one expression; each subquery form in them read as a subquery node."""
        pieces: List[str] = []
        forms: List[Any] = []
        written: List[str] = []
        subqueries: List[SqlQuery] = []
        text: List[str] = []

        def sentinel(form: Any, query: SqlQuery, begin: int, stop: int, gap: str, *, at: int) -> None:
            """``form`` read from tokens ``begin`` to ``stop``, its query's parentheses opening at ``at``."""
            subqueries.append(query)
            forms.append(form)
            written.append(self.written(at, stop))
            pieces.append(f"{gap}('{_SUBQUERY_SENTINEL}{len(forms) - 1}')")
            text.append(gap + self.written(begin, stop))

        i = first
        while i < end:
            token = self.tokens[i]
            gap = " " if i > first and token.start > self.tokens[i - 1].end else ""
            word = token.word()
            self.refuse_empty_per(i, first=first, end=end)
            row = self.row_in(i, end)
            if row is not None:
                spans, negated, at = row
                operands = tuple(self.read_span(a, b) for a, b in spans)
                query, stop = self.query_at(at)
                sentinel(("in", operands, negated, len(subqueries)), query, i, stop, gap, at=at)
                i = stop
            elif word == "exists" and i + 1 < end and self.opens_query(i + 1, end):
                query, stop = self.query_at(i + 1)
                sentinel(("exists", len(subqueries)), query, i, stop, gap, at=i + 1)
                i = stop
            elif word in _QUANTIFIERS and i > first and self.tokens[i - 1].raw in _CMP_OPS \
                    and self.tokens[i - 1].kind == "sym" and i + 1 < end and self.opens_query(i + 1, end):
                query, stop = self.query_at(i + 1)
                sentinel(("quantified", token.raw.upper(), len(subqueries)), query, i, stop, gap, at=i + 1)
                i = stop
            elif self.opens_query(i, end):
                query, stop = self.query_at(i)
                sentinel(("scalar", len(subqueries)), query, i, stop, gap, at=i)
                i = stop
            else:
                pieces.append(gap + token.written())
                text.append(gap + token.written())
                i += 1
        start = self.tokens[first].start
        source = "".join(pieces)
        tree = _statement_expr_tree(source, start=start)
        masked = ""
        if forms:
            tree = _SubqueryForms(forms=forms, texts=written, position=start).place(tree)
            masked = _SUBQUERY_MASK.sub("(NULL)", source)
        grouped = self.tokens[first].kind == "sym" and self.tokens[first].raw == "(" and self.matching(first) == end - 1
        return SqlExpr(tree=tree, text="".join(text), start=start, subqueries=tuple(subqueries), grouped=grouped,
                       masked=masked)

    def whole(self) -> SqlQuery:
        query = self.query()
        if self.peek() is not None:
            raise self.fail("expected the end of the query")
        return query

    def describe(self) -> SqlDescribe:
        self.expect("describe")
        parts = [self.name("a relation name", relation=True)]
        while self.at_sym("."):
            self.pos += 1
            parts.append(self.name("a relation name", relation=True))
        if self.peek() is not None:
            raise self.fail("DESCRIBE takes one relation name")
        return SqlDescribe(relation=tuple(parts))


def option_key(option: SqlOption) -> str:
    """``option``'s key as matched: exact when quoted, lower-cased otherwise."""
    return option.key.name if option.key.quoted else option.key.name.lower()


def _settings_by_keys(query: SqlQuery) -> SqlQuery:
    """The last select item's ``WITH (…)`` with no clause after the select list: the query's settings when all its keys
    are settings keys."""
    body = query.body
    if (not isinstance(body, SqlSelect) or query.settings is not None or query.order_by or query.limit is not None
            or query.offset is not None or body.source is not None or body.where is not None
            or body.group_by is not None or body.having is not None or body.qualify is not None):
        return query
    last = body.items[-1]
    options = last.options
    if options is None or not options.entries or any(option_key(e) not in SETTING_KEYS for e in options.entries):
        return query
    items = (*body.items[:-1], last.model_copy(update={"options": None}))
    return query.model_copy(update={"body": body.model_copy(update={"items": items}), "settings": options})


# ---- writing a statement tree ---------------------------------------------------
_PLAIN_NAME_RE = re.compile(r"(?a)[A-Za-z_]\w*")
_QUOTED_WORDS = _CLAUSE_WORDS | {"to", "measure", "extend", "metric", "relationship", "distinct", "all", "by",
                                  _QUALIFY}


def sql_name_text(name: str, *, quoted: bool = False) -> str:
    """``name`` as a statement writes it: bare when it reads back as itself, else double-quoted."""
    if not quoted and _PLAIN_NAME_RE.fullmatch(name) and name.lower() not in _QUOTED_WORDS | set(_VALUE_WORDS):
        return name
    return '"' + name.replace('"', '""') + '"'


def query_words_quoted(text: str, *, spellings: Optional[Mapping[str, str]] = None) -> str:
    """``text`` with each bare name spelled ``SELECT`` or ``WITH``, which a statement would read as a query,
    double-quoted in its declared spelling from ``spellings`` (folded name → spelling), else as written."""
    try:
        tree, spans = reference_spans(text)
    except ValueError:
        return text
    edits = [(spans[id(n)], n.name) for n in walk_parsed(tree)
             if isinstance(n, Ref) and not n.quoted and id(n) in spans and n.name.lower() in _QUERY_START]
    for (start, end), name in sorted(edits, reverse=True):
        spelled = (spellings or {}).get(name.casefold(), name)
        text = f"{text[:start]}{sql_name_text(spelled, quoted=True)}{text[end:]}"
    return text


def _name(name: SqlName) -> str:
    return sql_name_text(name.name, quoted=name.quoted)


def sql_value_text(value: Any) -> str:
    """A ``WITH (…)`` value as written: a literal, ``[…]`` or ``(k = v, …)``."""
    if value is None or isinstance(value, bool):
        return {None: "NULL", True: "TRUE", False: "FALSE"}[value]
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(sql_value_text(v) for v in value) + "]"
    if isinstance(value, Mapping):  # keys sorted: equal maps print alike
        entries = sorted(value.items(), key=lambda kv: str(kv[0]))
        return "(" + ", ".join(f"{sql_name_text(str(k))} = {sql_value_text(v)}" for k, v in entries) + ")"
    raise TypeError(f"a WITH value is a literal, a list or a map, not {type(value).__name__}")


def written_conjuncts(expr: SqlExpr) -> List[str]:
    """The written text of each operand of ``expr``'s outermost ``AND`` chain, unless one pair of parentheses wraps it or
    an ``OR`` joins it; an ``AND`` inside parentheses, a ``CASE`` or a ``BETWEEN`` is no split."""
    text = expr.text
    if expr.grouped:
        return [text]
    pieces, start, depth, between = [], 0, 0, False
    for token in _statement_tokens(text):
        step = _nesting_step(token)
        depth += step
        word = token.word()
        if step or depth or word not in ("or", "between", "and"):
            continue
        if word == "or":
            return [text]
        if word == "and" and not between:
            pieces.append(text[start:token.start].strip())
            start = token.end
        between = word == "between"
    return [*pieces, text[start:].strip()]


def _nesting_step(token: _Token) -> int:
    """How ``token`` changes the nesting a clause's top-level words sit outside: ``(`` and ``CASE`` open, ``)`` and
    ``END`` close."""
    if (token.kind == "sym" and token.raw == "(") or token.word() == "case":
        return 1
    if (token.kind == "sym" and token.raw == ")") or token.word() == "end":
        return -1
    return 0


def written_date_trunc(text: str) -> Optional[Tuple[str, str]]:
    """The unit and the written bucketed value of a ``date_trunc('<unit>', <value>)`` call written as ``text``."""
    tokens = _statement_tokens(text)
    if len(tokens) < 6 or not (tokens[0].word() == "date_trunc" and tokens[1].raw == "(" and tokens[2].kind == "string"
                                and tokens[3].raw == "," and tokens[-1].raw == ")"):
        return None
    depth = 0
    for token in tokens[1:-1]:  # the call's parentheses close at the last token only
        if token.kind == "sym" and token.raw in ("(", ")"):
            depth += 1 if token.raw == "(" else -1
            if depth == 0:
                return None
    unit = tokens[2].raw[1:-1].replace("''", "'")
    return unit, text[tokens[3].end:tokens[-1].start].strip()


def _expression_text(expr: SqlExpr) -> str:
    """``expr``'s text, parenthesised when a word in it would end it inside a statement; a ``--`` comment in it ends
    its line, so it comments out nothing after the expression."""
    text = expr.text
    if any(r.kind == "comment" and text.startswith("--", r.start) for r in _regions(text)):
        text += "\n"
    tokens = _statement_tokens(expr.text)
    depth = 0
    for i, token in enumerate(tokens):
        if token.kind == "sym" and token.raw in ("(", ")"):
            depth += 1 if token.raw == "(" else -1
            continue
        dotted = any(0 <= j < len(tokens) and tokens[j].raw == "." and tokens[j].kind == "sym" for j in (i - 1, i + 1))
        if depth == 0 and ((token.word() in (*_CLAUSE_WORDS, _QUALIFY) and not dotted) or token.raw in (",", ";")):
            return f"({text})"
    return text


def _options_text(options: Optional[SqlOptions]) -> str:
    if options is None:
        return ""
    entries = ", ".join(f"{_name(e.key)} = {sql_value_text(e.value)}" for e in options.entries)
    return f" WITH ({entries})"


def _item_text(item: SelectItem) -> str:
    if item.star is not None:
        return ".".join(_name(n) for n in item.star) + ".*" if item.star else "*"
    assert item.expr is not None
    text = f"METRIC({item.expr.text})" if item.metric else _expression_text(item.expr)
    if item.to_measure:
        return f"{text} TO MEASURE AS {_name(item.alias)}" if item.alias is not None else text
    alias = f" AS {_name(item.alias)}" if item.alias is not None else ""
    return text + alias + _options_text(item.options)


def _extend_entry_text(entry: ExtendMetric | ExtendRelationship) -> str:
    if isinstance(entry, ExtendMetric):
        expr = f" AS {_expression_text(entry.expr)}" if entry.expr is not None else ""
        return f"METRIC {_name(entry.name)}{expr}{_options_text(entry.options)}"
    name = f" {_name(entry.name)}" if entry.name is not None else ""
    columns = [", ".join(_name(c) for c in cs) for cs in (entry.from_columns, entry.to_columns)]
    return (f"RELATIONSHIP{name} TO {_name(entry.to)} ON ({columns[0]}) = ({columns[1]})"
            f"{_options_text(entry.options)}")


def _relation_text(source: Any) -> str:
    if isinstance(source, JoinedTable):
        return _join_text(source)
    alias = f" AS {_name(source.alias)}" if source.alias is not None else ""
    if isinstance(source, UnnestTable):
        ordinality = " WITH ORDINALITY" if source.ordinality else ""
        columns = f"({', '.join(_name(c) for c in source.columns)})" if source.columns else ""
        return f"UNNEST({', '.join(_expression_text(a) for a in source.args)}){ordinality}{alias}{columns}"
    if isinstance(source, DerivedTable):
        return f"({render_statement(source.query)}){alias}"
    return ".".join(_name(p) for p in source.parts) + alias


def _join_text(source: JoinedTable) -> str:
    kind = {"cross": "CROSS JOIN", "inner": "JOIN"}.get(source.kind, f"{source.kind.upper()} JOIN")
    kind = f"NATURAL {kind}" if source.natural else kind
    on = f" ON {_expression_text(source.condition)}" if source.condition is not None else ""
    if source.using:
        on = f" USING ({', '.join(_name(n) for n in source.using)})"
    right = _relation_text(source.right)
    right = f"({right})" if isinstance(source.right, JoinedTable) else right
    return f"{_relation_text(source.left)} {kind} {right}{on}"


def _body_text(body: Any) -> str:
    if isinstance(body, SqlQuery):
        return f"({render_statement(body)})"
    if isinstance(body, SetOperation):
        every = " ALL" if body.all else ""
        return f"{_body_text(body.left)} {body.op}{every} {_body_text(body.right)}"
    select: SqlSelect = body
    out = ["SELECT DISTINCT" if select.distinct else "SELECT", ", ".join(_item_text(i) for i in select.items)]
    if select.source is not None:
        out += ["FROM", _relation_text(select.source)]
    if select.where is not None:
        out += ["WHERE", _expression_text(select.where)]
    if select.group_by is not None:
        group = select.group_by
        out += ["GROUP BY", "ALL" if group.all else ", ".join(_grouping_text(e) for e in group.elements) or "()"]
    if select.having is not None:
        out += ["HAVING", _expression_text(select.having)]
    if select.qualify is not None:
        out += ["QUALIFY", _expression_text(select.qualify)]
    return " ".join(out)


def _grouping_text(element: GroupingElement) -> str:
    if element.kind == "key":
        assert element.expr is not None
        return _expression_text(element.expr) + _fill_text(element)
    if element.kind == "empty":
        return "()"
    members = f"({', '.join(_grouping_text(m) for m in element.members)})"
    return members if element.kind == "composite" else f"{element.kind} {members}"


def _fill_text(element: GroupingElement) -> str:
    """A grouping key's ``WITH FILL [FROM (<query>) | FROM <field>]``, else nothing."""
    if not element.fill:
        return ""
    if element.fill_field is not None:
        return f" WITH FILL FROM {_expression_text(element.fill_field)}"
    if element.fill_from is None:
        return " WITH FILL"
    return f" WITH FILL FROM ({render_statement(element.fill_from)})"


def _order_text(item: SqlOrderItem) -> str:
    nulls = f" NULLS {item.nulls.upper()}" if item.nulls is not None else ""
    return f"{_expression_text(item.expr)} {'DESC' if item.descending else 'ASC'}{nulls}"


def _count_text(count: int | Positional) -> str:
    return f"${count.number}" if isinstance(count, Positional) else str(count)


def render_statement(query: SqlQuery | SqlDescribe) -> str:
    """The one writer of SLayer SQL: ``query`` as statement text that ``parse_statement`` reads back to it."""
    if isinstance(query, SqlDescribe):
        return "DESCRIBE " + ".".join(_name(n) for n in query.relation)
    out = []
    entries = [f"EXTEND {_name(e.dataset)} ({', '.join(_extend_entry_text(x) for x in e.entries)})"
               for e in query.extensions]
    entries += [f"{_name(c.name)} AS ({render_statement(c.query)})" for c in query.ctes]
    if entries:
        out.append("WITH " + ", ".join(entries))
    out.append(_body_text(query.body))
    if query.order_by:
        out.append("ORDER BY " + ", ".join(_order_text(o) for o in query.order_by))
    if query.limit is not None:
        out.append(f"LIMIT {_count_text(query.limit)}")
    if query.offset is not None:
        out.append(f"OFFSET {_count_text(query.offset)}")
    out.append(_options_text(query.settings).strip())
    return " ".join(o for o in out if o)


def parse_statement(text: str) -> SqlQuery | SqlDescribe:
    """Parse one SLayer SQL statement (an optional trailing ``;``). Raises ``SlayerSqlSyntaxError`` with the offset
    where reading failed."""
    tokens: List[_Token] = []
    try:
        with _statement_wording():
            tokens = _statement_tokens(text)
            if tokens and tokens[-1].raw == ";" and tokens[-1].kind == "sym":
                tokens = tokens[:-1]
            if not tokens:
                raise _StatementSyntax("an empty statement", 0)
            parser = _StatementParser(text, tokens)
            return parser.describe() if tokens[0].word() == "describe" else parser.whole()
    except _StatementSyntax as problem:
        raise SlayerSqlSyntaxError(
            detail=problem.detail, position=problem.position, relation_word=problem.relation_word,
            suggestion=problem.suggestion or _quoted_alias_fix(tokens, position=problem.position)) from None
    except RecursionError:
        raise SlayerSqlSyntaxError(detail="the statement nests too deeply to read", position=0) from None


def _quoted_alias_fix(tokens: Sequence[_Token], *, position: int) -> Optional[str]:
    """The fix of a syntax error at ``position`` where a bare keyword stands for an alias the statement defines after
    ``AS``: the alias in double quotes. The keyword is the token there, or the one before a ``,``, ``FROM`` or the end
    there (an alias written without ``AS``)."""
    at = next((i for i, t in enumerate(tokens) if t.start >= position), len(tokens))
    here = tokens[at] if at < len(tokens) else None
    if here is None or here.raw == "," or here.word() == "from":
        at -= 1
    word = tokens[at].word() if 0 <= at < len(tokens) else None
    if word is None or word == "with" or word not in (*_CLAUSE_WORDS, _QUALIFY):
        return None
    for marker, named in zip(tokens, tokens[1:]):
        name = named.raw[1:-1].replace('""', '"') if named.kind == "ident" else named.raw
        if marker.word() == "as" and named.kind in ("word", "ident") and name.lower() == word:
            quoted = sql_name_text(name, quoted=True)
            return f"{tokens[at].raw} is a keyword here: write the alias in double quotes, {quoted}."
    return None


def parse_option_value(text: str) -> Any:
    """``text`` as one ``WITH (…)`` value: a literal, a list or a map. Raises ``SlayerSqlSyntaxError``."""
    try:
        tokens = _statement_tokens(text)
        parser = _StatementParser(text, tokens)
        value = parser.value()
        if parser.peek() is not None:
            raise parser.fail("expected the end of the value")
        return value
    except _StatementSyntax as problem:
        raise SlayerSqlSyntaxError(detail=problem.detail, position=problem.position) from None
    except RecursionError:
        raise SlayerSqlSyntaxError(detail="the value nests too deeply to read", position=0) from None


# ---------------------------------------------------------------------------
# Ossie formula language (``requires`` / ``derived_by``)
# ---------------------------------------------------------------------------


class FormulaStep(_BaseNode):
    """One step of a fact's path; ``args`` is ``None`` for a step written without parentheses."""

    name: str
    # Written double-quoted; not part of identity.
    quoted: bool = False
    args: Optional[Tuple[Any, ...]] = None

    def __eq__(self, other: object) -> bool:
        return isinstance(other, FormulaStep) and (self.name, self.args) == (other.name, other.args)

    def __hash__(self) -> int:
        return hash(("FormulaStep", self.name, self.args))


class FormulaFact(_BaseNode):
    """A path some step of which takes arguments: ``Person.earns(Money)``."""

    steps: Tuple[FormulaStep, ...]


class FormulaCall(_BaseNode):
    """``name(args)``: a function call or a concept applied to expressions."""

    name: str
    # Written double-quoted; not part of identity.
    quoted: bool = False
    args: Tuple[Any, ...] = ()

    def __eq__(self, other: object) -> bool:
        return isinstance(other, FormulaCall) and (self.name, self.args) == (other.name, other.args)

    def __hash__(self) -> int:
        return hash(("FormulaCall", self.name, self.args))


class FormulaExists(_BaseNode):
    """``EXISTS ( formula )``."""

    formula: Any


class FormulaAggregate(_BaseNode):
    """``METHOD[ values WHERE where GROUP BY group_by ]``."""

    method: str
    values: Tuple[Any, ...]
    where: Any = None
    group_by: Tuple[Any, ...] = ()


class FormulaWhere(_BaseNode):
    """``value WHERE ( condition )``."""

    value: Any
    condition: Any


FORMULA_AGGREGATES = ("AVG", "COUNT", "MAX", "MIN", "SUM")
_FORMULA_TOKEN_RE = re.compile(
    r"(?P<comment>--[^\n]*|/\*[\s\S]*?\*/)"
    r"|(?P<number>(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?)|(?P<string>'(?:[^']|'')*')"
    r'|(?P<ident>"(?:[^"]|"")+")|(?P<word>' + _RUN + r")|(?P<sym>==|!=|<>|<=|>=|[-+*/()\[\].,<>=])")
_FORMULA_RESERVED = frozenset({"and", "or", "not", "in", "where", "between"})
_FORMULA_COMPARISONS = frozenset(_CMP_OPS)


def _formula_tokens(text: str) -> List[_Token]:
    out: List[_Token] = []
    i = 0
    while i < len(text):
        if text[i].isspace():
            i += 1
            continue
        match = _FORMULA_TOKEN_RE.match(text, i)
        if match is None or match.lastgroup is None:
            raise _StatementSyntax(f"unexpected {text[i]!r}", i)
        if match.lastgroup != "comment":
            out.append(_Token(match.lastgroup, match.group(0), i, match.end()))
        i = match.end()
    return out


class _FormulaParser:
    """Recursive descent over a formula's tokens; precedence from loosest: OR, AND, NOT, comparison, ``+ -``,
    ``* /``, unary minus."""

    def __init__(self, text: str) -> None:
        self.text = text
        self.tokens = _formula_tokens(text)
        self.i = 0

    def whole(self) -> Any:
        node = self.formula()
        if self.i < len(self.tokens):
            raise self.problem(f"unexpected {self.tokens[self.i].raw!r}")
        return node

    def problem(self, detail: str) -> _StatementSyntax:
        return _StatementSyntax(detail, self.tokens[self.i].start if self.i < len(self.tokens) else len(self.text))

    def peek(self, ahead: int = 0) -> Optional[_Token]:
        return self.tokens[self.i + ahead] if self.i + ahead < len(self.tokens) else None

    def word(self, ahead: int = 0) -> Optional[str]:
        token = self.peek(ahead)
        return token.word() if token is not None else None

    def sym(self, *symbols: str) -> Optional[str]:
        token = self.peek()
        return token.raw if token is not None and token.kind == "sym" and token.raw in symbols else None

    def take_sym(self, *symbols: str) -> Optional[str]:
        found = self.sym(*symbols)
        if found is not None:
            self.i += 1
        return found

    def take_word(self, word: str) -> bool:
        if self.word() != word:
            return False
        self.i += 1
        return True

    def expect(self, symbol: str) -> None:
        if self.take_sym(symbol) is None:
            raise self.problem(f"expected {symbol!r}")

    def formula(self) -> Any:
        return self.chain("or", self.conjunction)

    def conjunction(self) -> Any:
        return self.chain("and", self.negation)

    def chain(self, word: str, operand: Callable[[], Any]) -> Any:
        operands = [operand()]
        while self.take_word(word):
            operands.append(operand())
        return operands[0] if len(operands) == 1 else BoolOp(op=word, operands=tuple(operands))

    def negation(self) -> Any:
        if self.take_word("not"):
            return UnaryOp(op="not", operand=self.negation())
        return self.comparison()

    def comparison(self) -> Any:
        left = self.value()
        operator = self.take_sym(*_FORMULA_COMPARISONS)
        if operator is not None:
            return Cmp(op=_CMP_OPS[operator], left=left, right=self.value(), single_eq=operator == "=")
        negate = self.word() == "not" and self.word(1) in ("in", "between")
        if negate:
            self.i += 1
        if self.take_word("in"):
            return Cmp(op=_NOT_IN if negate else "in", left=left, right=self.literal_list())
        if self.take_word("between"):
            low = self.value()
            if not self.take_word("and"):
                raise self.problem("expected AND")
            both = BoolOp(op="and", operands=(Cmp(op=">=", left=left, right=low),
                                              Cmp(op="<=", left=left, right=self.value())))
            return _negated(both, negate)
        return left

    def literal_list(self) -> TupleLit:
        # ``[ … ]`` and a trailing comma: ``requires`` entries the Mode B parser read before.
        if self.take_sym("("):
            close = ")"
        elif self.take_sym("["):
            close = "]"
        else:
            raise self.problem("expected '('")
        elements = [self.list_literal()]
        while self.take_sym(",") and self.sym(close) is None:
            elements.append(self.list_literal())
        self.expect(close)
        return TupleLit(elements=tuple(elements))

    def list_literal(self) -> Literal:
        negative = self.take_sym("-") is not None
        node = self.literal()
        if node is None or (negative and not isinstance(node.value, Decimal)):
            raise self.problem("expected a literal")
        return Literal(value=node.value.copy_negate()) if negative and isinstance(node.value, Decimal) else node

    def literal(self) -> Optional[Literal]:
        token = self.peek()
        if token is None:
            return None
        if token.kind == "number":
            try:
                node = Literal(value=Decimal(token.raw))
            except InvalidOperation:
                raise self.problem("the number is out of range") from None
        elif token.kind == "string":
            node = Literal(value=token.raw[1:-1].replace("''", "'"))
        elif token.word() in ("true", "false"):
            node = Literal(value=token.word() == "true")
        elif token.word() == "null":
            node = Literal(value=None)
        else:
            return None
        self.i += 1
        return node

    def value(self, *, filtered: bool = True) -> Any:
        """An expression; ``filtered`` reads a trailing ``WHERE ( … )`` as its filter."""
        node = self.fold(self.term, "+", "-")
        while filtered and self.word() == "where" and self.take_word("where"):
            self.expect("(")
            node = FormulaWhere(value=node, condition=self.formula())
            self.expect(")")
        return node

    def term(self) -> Any:
        return self.fold(self.signed, "*", "/")

    def fold(self, operand: Callable[[], Any], *operators: str) -> Any:
        node = operand()
        while (operator := self.take_sym(*operators)) is not None:
            node = Arith(op=operator, left=node, right=operand())
        return node

    def signed(self) -> Any:
        if self.take_sym("-"):
            return UnaryOp(op="-", operand=self.signed())
        if self.take_sym("+"):
            return self.signed()
        return self.primary()

    def primary(self) -> Any:
        if (node := self.literal()) is not None:
            return node
        if self.take_sym("("):
            node = self.formula()
            self.expect(")")
            return node
        token = self.peek()
        if token is None or token.kind not in ("word", "ident"):
            raise self.problem("expected an expression")
        word = token.word()
        following = self.peek(1)
        opens = following.raw if following is not None and following.kind == "sym" else None
        if word == "exists" and opens == "(":
            self.i += 2
            node = FormulaExists(formula=self.formula())
            self.expect(")")
            return node
        if opens == "[":
            return self.aggregate()
        if word in _FORMULA_RESERVED or word == "exists":
            raise self.problem(f"unexpected {token.raw!r}")
        return self.path()

    def aggregate(self) -> FormulaAggregate:
        method = (self.word() or "").upper()
        if method not in FORMULA_AGGREGATES:
            raise self.problem(f"unknown aggregate; the aggregates are {', '.join(FORMULA_AGGREGATES)}")
        self.i += 2
        values = self.sequence()
        where = self.formula() if self.take_word("where") else None
        group_by: Tuple[Any, ...] = ()
        if self.word() == "group" and self.word(1) == "by":
            self.i += 2
            group_by = self.sequence()
        self.expect("]")
        return FormulaAggregate(method=method, values=values, where=where, group_by=group_by)

    def sequence(self) -> Tuple[Any, ...]:
        items = [self.value(filtered=False)]
        while self.take_sym(","):
            items.append(self.value(filtered=False))
        return tuple(items)

    def name(self) -> Tuple[str, bool]:
        token = self.peek()
        if token is None or token.kind not in ("word", "ident"):
            raise self.problem("expected a name")
        self.i += 1
        if token.kind == "ident":
            return token.raw[1:-1].replace('""', '"'), True
        return token.raw, False

    def arguments(self) -> Optional[Tuple[Any, ...]]:
        if not self.take_sym("("):
            return None
        items = [self.value()]
        while self.take_sym(","):
            items.append(self.value())
        self.expect(")")
        return tuple(items)

    def path(self) -> Any:
        name, quoted = self.name()
        arguments = self.arguments()
        if arguments is not None:
            return FormulaCall(name=name, quoted=quoted, args=arguments)
        steps = [FormulaStep(name=name, quoted=quoted)]
        while self.take_sym("."):
            name, quoted = self.name()
            steps.append(FormulaStep(name=name, quoted=quoted, args=self.arguments()))
        if any(step.args is not None for step in steps):
            return FormulaFact(steps=tuple(steps))
        flags = tuple(step.quoted for step in steps)
        if len(steps) == 1:
            return Ref(name=steps[0].name, quoted=steps[0].quoted)
        return DottedRef(parts=tuple(step.name for step in steps), quoted=any(flags), quoted_parts=flags)


#: The deepest formula tree ``read_formula`` returns; recursive walks of a deeper one exhaust the stack.
MAX_FORMULA_DEPTH = 200


def _tree_depth(tree: Any) -> int:
    """The depth of ``tree``'s nodes, walked without recursion."""
    deepest, stack = 0, [(tree, 1)]
    while stack:
        node, depth = stack.pop()
        if isinstance(node, tuple):
            stack.extend((item, depth) for item in node)
        elif isinstance(node, _BaseNode):
            deepest = max(deepest, depth)
            stack.extend((getattr(node, f), depth + 1) for f in type(node).model_fields if f != "written_args")
    return deepest


def read_formula(text: str) -> Any:
    """The tree of an Ossie formula (a ``requires`` or ``derived_by`` entry); raises ``ValueError``. Pure syntax:
    names are not resolved."""
    try:
        tree = _FormulaParser(text).whole()
    except _StatementSyntax as problem:
        raise ValueError(f"Formula {text!r} does not read at column {problem.position + 1}: {problem.detail}.") from None
    except RecursionError:
        raise ValueError(f"Formula {text!r} nests too deeply to read.") from None
    if _tree_depth(tree) > MAX_FORMULA_DEPTH:
        raise ValueError(f"Formula {text!r} nests too deeply to read.")
    return tree


# ---- positional placeholders ------------------------------------------------------
class PositionalUse(BaseModel):
    """Where a placeholder stands: the ``SELECT`` it is read in with the queries enclosing it (outermost first), and
    the value it is compared or combined with (``None`` when it stands alone); ``count`` marks a row count."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    number: int
    operand: Any = None
    select: Optional[SqlSelect] = None
    queries: Tuple[SqlQuery, ...] = ()
    count: bool = False

    def probe(self) -> Optional[SqlQuery]:
        """``SELECT <operand> FROM <its SELECT's relation>``, the statement whose one column has the operand's type;
        ``None`` when the placeholder has no operand, or one holding a placeholder or a subquery."""
        if self.operand is None or self.select is None or any(
                isinstance(n, (Positional, *SUBQUERY_NODES)) for n in walk_parsed(self.operand)):
            return None
        item = SelectItem(expr=SqlExpr(tree=self.operand, text=statement_text(self.operand), start=0))
        return SqlQuery(ctes=tuple(c for q in self.queries for c in q.ctes),
                        extensions=self.queries[-1].extensions if self.queries else (),
                        body=SqlSelect(items=(item,), source=self.select.source))


def _expr_uses(tree: Any, *, select: Optional[SqlSelect], queries: Tuple[SqlQuery, ...]) -> Iterator[PositionalUse]:
    """Each placeholder under ``tree``, with the operand a comparison or an arithmetic operator pairs it with."""
    paired: Dict[int, Any] = {}
    for node in walk_parsed(tree):
        if isinstance(node, (Cmp, Arith)):
            paired.setdefault(id(node.left), node.right)
            paired.setdefault(id(node.right), node.left)
    for node in walk_parsed(tree):
        if isinstance(node, Positional):
            yield PositionalUse(number=node.number, operand=paired.get(id(node)), select=select, queries=queries)


def _statement_uses(node: Any, *, select: Optional[SqlSelect], queries: Tuple[SqlQuery, ...]) -> Iterator[PositionalUse]:
    """Each placeholder under statement node ``node``; ``select`` and ``queries`` are where its expressions read."""
    children: List[Tuple[Any, Optional[SqlSelect], Tuple[SqlQuery, ...]]] = []
    if isinstance(node, (tuple, list)):
        children = [(item, select, queries) for item in node]
    elif isinstance(node, SqlExpr):
        yield from _expr_uses(node.tree, select=select, queries=queries)
        children = [(node.subqueries, select, queries)]
    elif isinstance(node, SqlQuery):
        yield from (PositionalUse(number=c.number, count=True) for c in (node.limit, node.offset)
                    if isinstance(c, Positional))
        inner, body = (*queries, node), node.body if isinstance(node.body, SqlSelect) else None
        children = [(node.ctes, None, inner), (node.body, None, inner), (node.order_by, body, inner)]
    elif isinstance(node, _BaseNode):
        scope = node if isinstance(node, SqlSelect) else select
        children = [(getattr(node, field), scope, queries) for field in type(node).model_fields]
    for child, scope, held in children:
        yield from _statement_uses(child, select=scope, queries=held)


def positional_uses(statement: SqlQuery | SqlDescribe) -> List[PositionalUse]:
    """Every positional placeholder of ``statement`` where it stands, in reading order."""
    return list(_statement_uses(statement, select=None, queries=()))


def positional_count(statement: SqlQuery | SqlDescribe) -> int:
    """How many values ``statement`` takes: its highest placeholder number."""
    return max((use.number for use in positional_uses(statement)), default=0)


def positional_literal(value: Any) -> Any:
    """The literal node bound value ``value`` is; raises ``SlayerSqlParameterError`` for a value of no literal type."""
    if value is None or isinstance(value, (bool, str)):
        return Literal(value=value)
    if isinstance(value, int):
        return Literal(value=Decimal(value))
    if isinstance(value, (Decimal, float)):
        if not math.isfinite(value):
            raise SlayerSqlParameterError(reason=f"the value {value!r} is no number a statement can hold")
        return Literal(value=value if isinstance(value, Decimal) else Decimal(repr(value)))
    if isinstance(value, datetime.datetime):
        text = value.isoformat(sep=" ")
        if value.tzinfo is not None:
            return Cast(source=Literal(value=text), type_text="TIMESTAMPTZ")
        return TemporalLiteral(kind="timestamp", text=text)
    if isinstance(value, datetime.date):
        return TemporalLiteral(kind="date", text=value.isoformat())
    if isinstance(value, datetime.time) and value.tzinfo is None:
        return TemporalLiteral(kind="time", text=value.isoformat())
    raise SlayerSqlParameterError(reason=f"a value of type {type(value).__name__} is no literal a statement can hold")


class _Binding:
    """Replaces each positional placeholder of a statement tree with its literal node; with no ``literals`` each is
    a NULL of its type in ``types`` (untyped where it has none) and each row count absent, which types the statement
    without its values."""

    def __init__(self, literals: Optional[Sequence[Any]], *, types: Sequence[Optional[str]] = ()) -> None:
        self.literals = literals
        self.types = types
        self.memo: Dict[int, Any] = {}  # a node ``args`` and ``written_args`` share is rewritten once

    def literal(self, number: int) -> Any:
        if self.literals is not None:
            return self.literals[number - 1]
        kind = self.types[number - 1] if number <= len(self.types) else None
        return Literal(value=None) if kind is None else Cast(source=Literal(value=None), type_text=kind)

    def node(self, node: Any) -> Any:
        if isinstance(node, (tuple, list)):
            return type(node)(self.node(n) for n in node)
        if isinstance(node, Positional):
            return self.literal(node.number)
        if not isinstance(node, _BaseNode):
            return node
        if id(node) not in self.memo:
            self.memo[id(node)] = self.rewritten(node)
        return self.memo[id(node)]

    def rewritten(self, node: Any) -> Any:
        update = {f: self.node(getattr(node, f)) for f in type(node).model_fields}
        if isinstance(node, (SqlExpr, *SUBQUERY_NODES)):
            update["text"] = self.text(node.text)
        if isinstance(node, SqlExpr):
            update["masked"] = self.text(node.masked)
            if update["text"] != node.text:  # an unaliased item keeps the name it has unbound
                update["unbound"] = node.unbound or node.text
        if isinstance(node, SqlQuery):
            update["limit"], update["offset"] = self.count(node.limit, "LIMIT"), self.count(node.offset, "OFFSET")
        return node.model_copy(update=update)

    def count(self, count: Any, clause: str) -> Optional[int]:
        if not isinstance(count, Positional):
            return count
        if self.literals is None:
            return None
        literal = self.literal(count.number)
        value = literal.value if isinstance(literal, Literal) else None
        if not isinstance(value, Decimal) or value != value.to_integral_value() or value < 0:
            raise SlayerSqlParameterError(
                reason=f"{clause} takes a whole number; ${count.number} is bound to {statement_text(literal)}")
        return int(value)

    def text(self, text: str) -> str:
        """``text`` with each ``$N`` token written as its literal; a signed number is parenthesised."""
        out, at = [], 0
        for token in _statement_tokens(text):
            if token.kind != "positional":
                continue
            literal = self.literal(token.number)
            written = statement_text(literal)
            if _precedence(literal, style=_Style.STATEMENT) < _P_ATOM:
                written = f"({written})"
            out += [text[at:token.start], written]
            at = token.end
        return "".join(out) + text[at:]


def bind_positionals(statement: SqlQuery | SqlDescribe, values: Optional[Sequence[Any]]) -> SqlQuery | SqlDescribe:
    """``statement`` with each positional placeholder replaced by the literal of its value in ``values``, in order.
    Raises ``SlayerSqlParameterError`` for a placeholder with no value, a value with no placeholder, or a value of
    no literal type."""
    given, wanted = list(values or ()), positional_uses(statement)
    count = max((use.number for use in wanted), default=0)
    if len(given) > count:
        raise SlayerSqlParameterError(reason=f"the statement has {count} placeholder{'' if count == 1 else 's'}, "
                                             f"{len(given)} values were given")
    missing = next((use.number for use in wanted if use.number > len(given)), None)
    if missing is not None:
        raise SlayerSqlParameterError(reason=f"no value for the placeholder ${missing} (parameter {missing}); "
                                             f"{len(given)} of {count} values were given")
    if not count:
        return statement
    return _Binding([positional_literal(v) for v in given]).node(statement)


def unbound_positionals(statement: SqlQuery | SqlDescribe,
                        types: Sequence[Optional[str]] = ()) -> SqlQuery | SqlDescribe:
    """``statement`` with each positional placeholder read as a NULL of its type in ``types`` (cast type names, in
    placeholder order; untyped where none is given) and each placeholder row count dropped: the statement its columns
    are typed from before any value is bound."""
    return _Binding(None, types=types).node(statement) if positional_uses(statement) else statement


__all__ = [
    "Positional", "PositionalUse", "SqlDescribe", "bind_positionals", "positional_count", "positional_literal",
    "positional_uses", "statement_expression_reading", "unbound_positionals", "unreadable_unit",
    "FORMULA_AGGREGATES", "FormulaAggregate", "FormulaCall", "FormulaExists", "FormulaFact", "FormulaStep",
    "FormulaWhere", "read_formula",
    "AggOf", "Filtered", "Cte", "DerivedTable", "Exists", "GroupBy", "GroupingElement", "InSubquery", "JoinedTable", "Quantified",
    "ScalarSubquery", "SUBQUERY_NODES", "SelectItem", "SetOperation", "SqlExpr", "SqlName",
    "SqlOrderItem", "SqlQuery", "SqlSelect", "TableName", "parse_option_value", "parse_statement",
    "Extend", "ExtendMetric", "ExtendRelationship", "ITEM_OPTION_KEYS", "SETTING_KEYS", "SqlOption", "SqlOptions",
    "binds_in_strings", "option_key", "render_statement", "sql_name_text", "sql_value_text", "written_conjuncts",
    "written_date_trunc",
    "ARRAY_AGG", "sql_array_agg", "OrderItem",
    "AggCall", "ArrayLit", "AsOf", "Arith", "BoolOp", "CallSource", "Cast", "Cmp", "DottedRef", "Literal", "ParsedExpr",
    "BoundVariable", "Placeholder", "Ref", "ScalarCall", "StarSource", "TemporalLiteral", "TransformCall", "TupleLit", "UnaryOp",
    "CallSpan", "DateTrunc", "MappingExpression", "NamedArg", "DATE_TRUNC_FORM", "call_spans", "legacy_spans",
    "parse_mapping_expression", "MappedValue", "mapped_value", "RequiresReading", "read_requires",
    "aggregation_reading", "bind_variables", "statement_expression", "statement_parameters", "call_keywords", "call_source", "canonical_metric_text",
    "classify_arguments", "colon_twin", "comparison_hint",
    "bare_literal_text", "dataset_star_of", "dotted_quoting", "drop_root_hop", "drop_root_qualifier", "has_bindings", "keyword_spelling", "leaf_quoted",
    "map_refs", "metric_dependency_problems", "metric_text_at_path", "onto_path",
    "quote_blind_metric_text", "rebased_ref", "statement_text",
    "parse_bound_expr", "parse_expr", "parse_template", "placeholder_names", "positional_hint", "referenced_paths",
    "ref_text", "respell_portable", "respell_references", "rewrite_colon_spans", "root_relative", "split_entity_agg_ref", "StringLiteralSpan",
    "string_literal_spans", "text_paths", "text_references", "unknown_call_hint", "unknown_calls",
    "unknown_calls_reason", "value_text", "variable_names", "bare_variable_names", "string_variable_names",
    "text_variable_names",
    "walk_parsed", "walk_parsed_refs", "wildcard_ref",
]
