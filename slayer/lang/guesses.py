"""What a name that names nothing may have meant: the guesses and listings of SLayer SQL's name errors."""

from __future__ import annotations

from typing import Dict, List, Optional, Sequence, Tuple

from slayer.core.errors import SlayerSqlSyntaxError
from slayer.core.names import close_match, quoted_name
from slayer.core.spine_names import TIME_SPINE_DATASET
from slayer.core.syntax import SqlName, sql_name_text
from slayer.lang.catalog import CatalogModel, CatalogResolver

#: The most datasets an unknown bare relation name lists.
MAX_LISTED = 20


def guess_text(guess: Optional[str]) -> Optional[str]:
    return f"Did you mean '{guess}'?" if guess is not None else None


def _path(parts: Sequence[str]) -> str:
    return ".".join(sql_name_text(p) for p in parts)


def relation_guess(written: Sequence[SqlName], *, models: Sequence[CatalogModel],
                   ctes: Sequence[str] = ()) -> Optional[str]:
    """The ``Did you mean`` of relation ``written``: among the bare names in scope (datasets, ``ctes``, the time spine)
    for a bare name, among the ``<model>.<dataset>`` names for a qualified one."""
    if len(written) == 1:
        bare = [*ctes, *(d for m in models for d in m.datasets), TIME_SPINE_DATASET]
        guess = close_match(name=written[0].name, candidates=bare)
        return guess_text(sql_name_text(guess) if guess is not None else None)
    if len(written) != 2:
        return None
    by_text: Dict[str, Tuple[str, str]] = {f"{m.name}.{d}": (m.name, d) for m in models for d in m.datasets}
    guess = close_match(name=".".join(n.name for n in written), candidates=by_text)
    return guess_text(_path(by_text[guess]) if guess is not None else None)


async def listed_datasets(models: Sequence[CatalogModel], *, resolver: CatalogResolver) -> List[str]:
    """The ``<model>.<dataset>`` names of ``models``' datasets an error lists: none ``resolver`` leaves unlisted."""
    out: List[str] = []
    for model in models:
        unlisted = set(await resolver.unlisted(model))
        out += [f"{model.name}.{d}" for d in model.datasets if d not in unlisted]
    return list(dict.fromkeys(out))


async def bare_listing(models: Sequence[CatalogModel], *, resolver: CatalogResolver) -> List[str]:
    """The datasets in scope an unknown bare relation name lists: at most ``MAX_LISTED``, else none."""
    listed = await listed_datasets(models, resolver=resolver)
    return listed if len(listed) <= MAX_LISTED else []


def in_scope(models: Sequence[CatalogModel], *, data_source: Optional[str]) -> List[CatalogModel]:
    """``models`` a statement reads under ``data_source``, aliases left out."""
    return [m for m in models if not m.alias and (data_source is None or m.data_source == data_source)]


async def suggested_syntax_error(error: SlayerSqlSyntaxError, *, resolver: CatalogResolver,
                                 data_source: Optional[str]) -> SlayerSqlSyntaxError:
    """``error`` with its suggestion when a keyword stands where a relation name does: to double-quote it when a
    dataset in scope has its name, else the bare relation guess."""
    word = error.relation_word
    if word is None:
        return error
    models = in_scope(await resolver.models(), data_source=data_source)
    named = sorted({d for m in models for d in m.datasets if d.casefold() == word.casefold()})
    if named:
        quoted = " or ".join(quoted_name(d) for d in ([word] if word in named else named))
        suggestion: Optional[str] = f"Write {quoted} in double quotes: {word} is a keyword."
    else:
        suggestion = relation_guess([SqlName(name=word)], models=models)
    if suggestion is None:
        return error
    return SlayerSqlSyntaxError(detail=error.detail, position=error.position, relation_word=word,
                                suggestion=suggestion)
