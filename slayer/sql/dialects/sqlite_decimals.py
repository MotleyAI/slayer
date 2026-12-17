"""SQLite's exact ``Decimal``: a value is decimal text, computed by the functions SLayer registers on a connection."""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Callable
from decimal import ROUND_CEILING, ROUND_DOWN, ROUND_FLOOR, ROUND_HALF_UP, Context, Decimal, localcontext
from fractions import Fraction
from typing import Any, Optional

#: The collation a ``Decimal`` value carries: equal values compare equal, whatever their trailing zeros.
DECIMAL_COLLATION = "SLAYER_DECIMAL"
#: Room for any exact sum or product of the values SQLite holds.
_CONTEXT = Context(prec=2000)
_NUMBER_TEXT = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")


def decimal_of(value: Any) -> Optional[Decimal]:
    """A number, or number text, as the exact decimal it is; ``None`` for NULL and anything else."""
    if isinstance(value, bool):
        return Decimal(int(value))
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(repr(value)) if math.isfinite(value) else None
    if isinstance(value, str):
        text = value.strip()
        return Decimal(text) if _NUMBER_TEXT.fullmatch(text) else None
    return None


def decimal_text(value: Optional[Decimal]) -> Optional[str]:
    """``value`` as decimal text, never in exponent form."""
    return None if value is None else format(value, "f")


def _exact(fn: Callable[..., Optional[Decimal]]) -> Callable[..., Optional[str]]:
    """``fn`` over decimal arguments, NULL when any is NULL or not a number."""
    def wrapped(*args: Any) -> Optional[str]:
        values = [decimal_of(a) for a in args]
        if any(v is None for v in values):
            return None
        with localcontext(_CONTEXT):
            return decimal_text(fn(*values))
    return wrapped


def _modulo(a: Decimal, b: Decimal) -> Optional[Decimal]:
    return None if b == 0 else a % b  # the dividend's sign, as SQL's ``%``


def _digits(n: Decimal) -> int:
    return int(n)


def _rounded(a: Decimal, n: Decimal, *, rounding: str) -> Decimal:
    exponent = -_digits(n)
    if exponent <= int(a.as_tuple().exponent):
        return a
    return a.quantize(Decimal(1).scaleb(exponent), rounding=rounding)


def _cmp(a: Any, b: Any) -> Optional[int]:
    x, y = decimal_of(a), decimal_of(b)
    if x is None or y is None:
        return None
    return (x > y) - (x < y)


def _distinct(a: Any, b: Any) -> int:
    """``a IS DISTINCT FROM b`` over decimals: 1 or 0, never NULL."""
    if a is None or b is None:
        return int((a is None) != (b is None))
    return int(_cmp(a, b) != 0)


def quotient(a: Any, b: Any, n: Any, truncate: Any) -> Optional[str]:
    """``round|trunc(a / b, n)``: the true quotient rounded once, half away from zero or toward zero."""
    x, y = decimal_of(a), decimal_of(b)
    if x is None or y is None or n is None or y == 0:
        return None
    digits = int(n)
    exact = Fraction(x) / Fraction(y) * Fraction(10) ** digits
    whole, rest = divmod(abs(exact.numerator), exact.denominator)
    if not truncate and 2 * rest >= exact.denominator:
        whole += 1
    units = -whole if exact < 0 else whole
    with localcontext(_CONTEXT):
        return decimal_text(Decimal(units).scaleb(-digits))


def cast_decimal(value: Any, precision: Any, scale: Any) -> Optional[str]:
    """A cast to ``DECIMAL(precision, scale)``: rounded half away from zero; NULL for other text or overflow."""
    exact = decimal_of(value)
    if exact is None:
        return None
    with localcontext(_CONTEXT):
        rounded = exact.quantize(Decimal(1).scaleb(-int(scale)), rounding=ROUND_HALF_UP)
    if rounded and rounded.adjusted() >= int(precision) - int(scale):
        return None
    return decimal_text(rounded)


def collate(a: str, b: str) -> int:
    """The ``SLAYER_DECIMAL`` order: by value; text that is no number after every number, by its text."""
    x, y = decimal_of(a), decimal_of(b)
    if x is not None and y is not None:
        return (x > y) - (x < y)
    if (x is None) != (y is None):
        return 1 if x is None else -1
    return (a > b) - (a < b)


class DecimalSum:
    """``sum`` over decimals, as an aggregate and under a window frame (a leaving row is subtracted exactly)."""

    def __init__(self) -> None:
        self._total = Decimal(0)
        self._count = 0

    def step(self, value: Any) -> None:
        d = decimal_of(value)
        if d is not None:
            with localcontext(_CONTEXT):
                self._total += d
            self._count += 1

    def inverse(self, value: Any) -> None:
        d = decimal_of(value)
        if d is not None:
            with localcontext(_CONTEXT):
                self._total -= d
            self._count -= 1

    def value(self) -> Optional[str]:
        return decimal_text(self._total) if self._count else None

    def finalize(self) -> Optional[str]:
        return self.value()


class _DecimalExtremum:
    """``min`` / ``max`` over decimals, under a window frame too; the extreme value's own text is returned."""

    _pick: Callable[..., Decimal]

    def __init__(self) -> None:
        self._held: Counter[Decimal] = Counter()
        self._text: dict[Decimal, str] = {}

    def step(self, value: Any) -> None:
        d = decimal_of(value)
        if d is not None:
            self._held[d] += 1
            self._text.setdefault(d, value if isinstance(value, str) else decimal_text(d) or "")

    def inverse(self, value: Any) -> None:
        d = decimal_of(value)
        if d is not None:
            self._held[d] -= 1
            if not self._held[d]:
                del self._held[d]
                del self._text[d]

    def value(self) -> Optional[str]:
        return self._text[type(self)._pick(self._held)] if self._held else None

    def finalize(self) -> Optional[str]:
        return self.value()


class DecimalMin(_DecimalExtremum):
    _pick = min


class DecimalMax(_DecimalExtremum):
    _pick = max


class DecimalPercentileDisc:
    """``percentile_disc(value, p)`` over decimals: the smallest value whose cumulative share reaches ``p``."""

    def __init__(self) -> None:
        self._values: list[tuple[Decimal, Any]] = []
        self._p: Optional[Fraction] = None

    def step(self, value: Any, p: Any) -> None:
        if p is not None:
            self._p = Fraction(Decimal(p if isinstance(p, str) else str(p)))
        d = decimal_of(value)
        if d is not None:
            self._values.append((d, value))

    def finalize(self) -> Any:
        if not self._values or self._p is None:
            return None
        ordered = sorted(self._values, key=lambda pair: pair[0])
        return ordered[max(0, math.ceil(self._p * len(ordered)) - 1)][1]


#: ``(name, narg, fn)`` of each scalar function.
DECIMAL_FUNCTIONS: tuple[tuple[str, int, Callable[..., Any]], ...] = (
    ("slayer_dec", 1, lambda x: decimal_text(decimal_of(x))),
    ("slayer_dec_add", 2, _exact(lambda a, b: a + b)),
    ("slayer_dec_sub", 2, _exact(lambda a, b: a - b)),
    ("slayer_dec_mul", 2, _exact(lambda a, b: a * b)),
    ("slayer_dec_mod", 2, _exact(_modulo)),
    ("slayer_dec_neg", 1, _exact(lambda a: -a)),
    ("slayer_dec_abs", 1, _exact(lambda a: a.copy_abs())),
    ("slayer_dec_ceil", 1, _exact(lambda a: a.to_integral_value(rounding=ROUND_CEILING))),
    ("slayer_dec_floor", 1, _exact(lambda a: a.to_integral_value(rounding=ROUND_FLOOR))),
    ("slayer_dec_round", 2, _exact(lambda a, n: _rounded(a, n, rounding=ROUND_HALF_UP))),
    ("slayer_dec_trunc", 2, _exact(lambda a, n: _rounded(a, n, rounding=ROUND_DOWN))),
    ("slayer_dec_cmp", 2, _cmp),
    ("slayer_dec_distinct", 2, _distinct),
    ("slayer_dec_quotient", 4, quotient),
)
#: ``(name, narg, class)`` of each window-capable aggregate.
DECIMAL_WINDOW_AGGREGATES: tuple[tuple[str, int, type], ...] = (
    ("slayer_dec_sum", 1, DecimalSum),
    ("slayer_dec_min", 1, DecimalMin),
    ("slayer_dec_max", 1, DecimalMax),
)
#: ``(name, narg, class)`` of each plain aggregate.
DECIMAL_AGGREGATES: tuple[tuple[str, int, type], ...] = (
    ("slayer_dec_percentile_disc", 2, DecimalPercentileDisc),
)


def register_decimal_functions(dbapi_connection: Any) -> None:
    """Register the decimal functions, aggregates and collation on a fresh DBAPI connection."""
    for name, narg, fn in DECIMAL_FUNCTIONS:
        dbapi_connection.create_function(name, narg, fn, deterministic=True)
    for name, narg, cls in DECIMAL_WINDOW_AGGREGATES:
        dbapi_connection.create_window_function(name, narg, cls)
    for name, narg, cls in DECIMAL_AGGREGATES:
        dbapi_connection.create_aggregate(name, narg, cls)
    dbapi_connection.create_collation(DECIMAL_COLLATION, collate)
