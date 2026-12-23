"""SlayerModel v13 / SlayerQuery v5 / Memory v3 (re-applied at v14 / v6 / v4): a stored bare ``rank(`` / ``dense_rank(`` keeps its descending order.

Stored-only steps: a fresh payload's bare call stays bare and fails with the missing-direction error.
"""

import io
import tokenize
from collections.abc import Callable
from typing import Any, Protocol

from slayer.core.vocabulary import is_noop_alias
from slayer.storage.document_keys import LEGACY_KEYS, DocumentKeys
from slayer.storage.migrations import is_legacy_root_extension, register_migration, stamp_stored

_DIRECTED = frozenset({"rank", "dense_rank"})
_OPEN = frozenset({"(", "[", "{"})
_CLOSE = frozenset({")", "]", "}"})
_SKIP = frozenset({tokenize.NL, tokenize.NEWLINE, tokenize.COMMENT, tokenize.INDENT, tokenize.DEDENT})
_DESC = "direction='desc'"
_ORDERING_KWARGS = frozenset({"direction", "order_by"})


def add_desc_direction(text: str) -> str:
    """Give every ``rank(`` / ``dense_rank(`` call lacking a top-level ``direction=`` and ``order_by=`` a ``direction='desc'``; untokenisable text is returned unchanged."""
    try:
        tokens = [t for t in tokenize.generate_tokens(io.StringIO(text).readline) if t.type not in _SKIP]
    except (tokenize.TokenError, SyntaxError):
        return text
    if any(t.type == tokenize.ERRORTOKEN for t in tokens):
        return text
    line_starts = [0]
    for line in text.splitlines(keepends=True):
        line_starts.append(line_starts[-1] + len(line))
    inserts: list[tuple[int, str]] = []
    for i in range(len(tokens)):
        if not _is_directed_call(tokens=tokens, i=i):
            continue
        close, has_ordering = _scan_call(tokens=tokens, open_index=i + 1)
        if close is None or has_ordering or close == i + 2:
            continue
        before = tokens[close - 1]
        piece = f" {_DESC}" if before.string == "," else f", {_DESC}"
        row, col = tokens[close].start
        inserts.append((line_starts[row - 1] + col, piece))
    for offset, piece in sorted(inserts, reverse=True):
        text = text[:offset] + piece + text[offset:]
    return text


def _is_directed_call(*, tokens: list[tokenize.TokenInfo], i: int) -> bool:
    tok = tokens[i]
    return (
        tok.type == tokenize.NAME and tok.string in _DIRECTED
        and i + 1 < len(tokens) and tokens[i + 1].string == "("
        and not (i > 0 and tokens[i - 1].string == ".")
    )


def _scan_call(*, tokens: list[tokenize.TokenInfo], open_index: int) -> tuple[int | None, bool]:
    """Index of the ``)`` matching ``tokens[open_index]``, and whether a top-level ``direction=`` or ``order_by=`` sits inside."""
    depth = 0
    has_ordering = False
    for j in range(open_index, len(tokens)):
        s = tokens[j].string
        if tokens[j].type == tokenize.OP and s in _OPEN:
            depth += 1
        elif tokens[j].type == tokenize.OP and s in _CLOSE:
            depth -= 1
            if depth == 0:
                return j, has_ordering
        elif (depth == 1 and s in _ORDERING_KWARGS and tokens[j - 1].string in ("(", ",")
              and j + 1 < len(tokens) and tokens[j + 1].string == "="):
            has_ordering = True
    return None, has_ordering


TextRewrite = Callable[[str], str]
_BoundRewrite = Callable[[str, str], str]


class FieldRewrite(Protocol):
    """A rewrite told the stored field it rewrites (``measures[2].formula``) and whether it is the query's filter."""

    def __call__(self, text: str, field: str, /, *, filter: bool) -> str: ...


def _bound(fn: FieldRewrite, *, filter: bool) -> _BoundRewrite:
    return lambda text, where: fn(text, where, filter=filter)


def _rewrite_key(item: Any, key: str, fn: _BoundRewrite, where: str) -> Any:
    if isinstance(item, dict) and isinstance(item.get(key), str):
        return {**item, key: fn(item[key], f"{where}.{key}")}
    return item


def _item(where: str, index: int, item: Any) -> str:
    """``where['name']`` for a named (or aliased) item, else ``where[index]``."""
    name = item.get("name", item.get("alias")) if isinstance(item, dict) else None
    return f"{where}[{name!r}]" if isinstance(name, str) and name else f"{where}[{index}]"


def _rewrite_items(value: Any, rewrite, where: str) -> Any:
    if isinstance(value, list):
        return [rewrite(v, _item(where, i, v)) for i, v in enumerate(value)]
    return rewrite(value, where)


def _rewrite_text(value: Any, fn: _BoundRewrite, where: str) -> Any:
    return fn(value, where) if isinstance(value, str) else value


def _rewrite_metric(item: Any, fn: _BoundRewrite, where: str, keys: DocumentKeys) -> Any:
    return fn(item, where) if isinstance(item, str) else _rewrite_key(item, keys.query_metric_text, fn, where)


def _rewrite_dimension(item: Any, fn: _BoundRewrite, where: str, keys: DocumentKeys) -> Any:
    """``item``'s field rewritten; an alias that was a no-op for the old field is dropped with it."""
    if isinstance(item, str):
        return fn(item, where)
    out = _rewrite_key(item, keys.dimension_text, fn, where)
    old = item.get(keys.dimension_text) if isinstance(item, dict) else None
    alias = "alias" if keys.dimension_text == "field" else "name"
    if out is item or out.get(keys.dimension_text) == old or not is_noop_alias({"field": old, "alias": item.get(alias)}):
        return out
    return {k: v for k, v in out.items() if k != alias}


def _rewrite_time_dimension(item: Any, fn: _BoundRewrite, where: str, keys: DocumentKeys) -> Any:
    if isinstance(item, str):
        return fn(item, where)
    return _rewrite_key(_rewrite_key(item, keys.time_field, fn, where), "column", fn, where)


def _rewrite_order(item: Any, fn: _BoundRewrite, where: str, keys: DocumentKeys) -> Any:
    if not isinstance(item, dict):
        return _rewrite_text(item, fn, where)
    if keys.order_field in item or "direction" in item:
        # An expression sort key persists as a placeholder field plus its raw expression.
        return _rewrite_key(_rewrite_key(item, keys.order_field, fn, where), keys.raw_expression, fn, where)
    return {_rewrite_text(k, fn, where): v for k, v in item.items()}


def _rewrite_whole_text(value: Any, fn: _BoundRewrite, where: str, keys: DocumentKeys) -> Any:
    return _rewrite_text(value, fn, where)


def _text_only(fn: TextRewrite) -> FieldRewrite:
    return lambda text, _where, *, filter: fn(text)


def _metric_expressions(metrics: list, fn: FieldRewrite, where: str, keys: DocumentKeys = LEGACY_KEYS) -> list:
    bound = _bound(fn, filter=False)
    return [_rewrite_key(m, keys.expression, bound, _item(where, i, m)) for i, m in enumerate(metrics)]


def rewrite_dataset_texts_at(data: dict, fn: FieldRewrite, keys: DocumentKeys = LEGACY_KEYS) -> dict:
    """Apply ``fn`` to every metric expression with its field; mark nested stored queries as stored."""
    if isinstance(data.get(keys.metrics), list):
        data[keys.metrics] = _metric_expressions(data[keys.metrics], fn, keys.metrics, keys)
    if isinstance(data.get("source_queries"), list):
        data["source_queries"] = [stamp_stored(q) for q in data["source_queries"]]
    return data


def rewrite_dataset_texts(data: dict, fn: TextRewrite, keys: DocumentKeys = LEGACY_KEYS) -> dict:
    """Apply ``fn`` to every metric expression; mark nested stored queries as stored."""
    return rewrite_dataset_texts_at(data, _text_only(fn), keys)


def _rewrite_query_fields(data: dict, fn: FieldRewrite, keys: DocumentKeys) -> dict:
    for field, rewrite in (
        (keys.query_metrics, _rewrite_metric), (keys.query_filter, _rewrite_whole_text),
        ("dimensions", _rewrite_dimension), ("time_dimensions", _rewrite_time_dimension), ("order", _rewrite_order),
        ("main_time_dimension", _rewrite_whole_text),
    ):
        if data.get(field) is not None:
            bound = _bound(fn, filter=field == keys.query_filter)
            data[field] = _rewrite_items(
                data[field], lambda item, where, rewrite=rewrite, bound=bound: rewrite(item, bound, where, keys), field,
            )
    return data


def rewrite_query_fields(data: dict, fn: TextRewrite, keys: DocumentKeys = LEGACY_KEYS) -> dict:
    """Apply ``fn`` to every Mode-B field of the query itself."""
    return _rewrite_query_fields(data, _text_only(fn), keys)


def rewrite_query_texts_at(data: dict, fn: FieldRewrite, keys: DocumentKeys = LEGACY_KEYS) -> dict:
    """Apply ``fn`` to every Mode-B field with its field path; mark an inline dataset as stored."""
    data = _rewrite_query_fields(data, fn, keys)
    source = data.get(keys.population)
    if isinstance(source, dict):
        if is_legacy_root_extension(source):
            if isinstance(source.get(keys.metrics), list):
                data[keys.population] = {**source, keys.metrics: _metric_expressions(
                    source[keys.metrics], fn, f"{keys.population}.{keys.metrics}", keys)}
        else:
            data[keys.population] = stamp_stored(source)
    if isinstance(data.get("extensions"), list):
        data["extensions"] = [
            {**e, keys.metrics: _metric_expressions(e[keys.metrics], fn, f"extensions[{i}].{keys.metrics}", keys)}
            if isinstance(e, dict) and isinstance(e.get(keys.metrics), list) else e
            for i, e in enumerate(data["extensions"])
        ]
    return data


def rewrite_query_texts(data: dict, fn: TextRewrite, keys: DocumentKeys = LEGACY_KEYS) -> dict:
    """Apply ``fn`` to every Mode-B field; mark an inline dataset as stored."""
    return rewrite_query_texts_at(data, _text_only(fn), keys)


def rewrite_dataset_ranks(data: dict) -> dict:
    """Fill ``direction='desc'`` into measure formulas; mark nested stored queries as stored."""
    return rewrite_dataset_texts(data, add_desc_direction)


def rewrite_query_ranks(data: dict) -> dict:
    """Fill ``direction='desc'`` into every Mode-B field; mark an inline model as stored."""
    return rewrite_query_texts(data, add_desc_direction)


def stamp_memory_query(data: dict) -> dict:
    """Mark the bundled query as stored."""
    if isinstance(data.get("query"), dict):
        data["query"] = stamp_stored(data["query"])
    return data


register_migration(entity="SlayerModel", source_version=12, stored_only=True)(rewrite_dataset_ranks)
register_migration(entity="SlayerQuery", source_version=4, stored_only=True)(rewrite_query_ranks)
register_migration(entity="Memory", source_version=2, stored_only=True)(stamp_memory_query)
