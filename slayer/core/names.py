"""The one name matcher: unquoted names fold case, quoted names match exactly then by Ossie's normalized form,
the exact spelling wins."""

from __future__ import annotations

import difflib
import re
from functools import lru_cache
from typing import Callable, Iterable, List, Optional, Sequence, Tuple

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.errors import AmbiguousReferenceError


#: An unquoted name: letters, digits and underscores, not starting with a digit.
NAME_PATTERN = re.compile(r"^[a-zA-Z_]\w*$", re.ASCII)
#: A bare identifier of the importers' source languages (Cube, dbt): an ASCII head, then word characters.
IDENTIFIER_RE = re.compile(r"^[a-zA-Z_]\w*$")


def is_regular_name(name: str) -> bool:
    """Whether ``name`` is a regular identifier: an unquoted name that, written bare, reads back as itself."""
    return NAME_PATTERN.match(name) is not None and _reads_unquoted(name)


def name_rule_problem(name: str, *, label: str) -> Optional[str]:
    """Why ``name`` cannot be a declared name (empty), else ``None``."""
    if not name:
        return f"{label} must be a non-empty string."
    return None


def check_name(name: str, *, label: str) -> str:
    """``name`` when it is a valid declared name; raises ``ValueError`` naming the problem."""
    problem = name_rule_problem(name, label=label)
    if problem is not None:
        raise ValueError(problem)
    return name


def quoted_segment(text: str) -> Optional[str]:
    """The name one double-quoted identifier ``text`` spells, else ``None``."""
    if len(text) < 3 or text[0] != '"' or text[-1] != '"' or '"' in text[1:-1].replace('""', ""):
        return None
    return text[1:-1].replace('""', '"')


def written_name(text: str, *, label: str) -> str:
    """The name an alias ``text`` writes: one double-quoted identifier unquoted, else ``text`` exactly."""
    return check_name(quoted_segment(text) or text, label=label)


def quoted_name(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def spelled_name(name: str) -> str:
    """``name`` as a Mode-B reference segment: bare when it is a plain name, else double-quoted."""
    return name if is_regular_name(name) else quoted_name(name)


def qualified_reference(*segments: str) -> str:
    """The dotted reference of ``segments`` (a dataset first), each spelled as a segment."""
    return ".".join(spelled_name(s) for s in segments)


def entity_reference(data_source: str, *names: str) -> str:
    """An entity's reference: its datasource's name as written, then each further name spelled as a segment."""
    return ".".join((data_source, *map(spelled_name, names)))


def normalized_identifier(name: str, *, quoted: bool) -> str:
    """Ossie Layer 1's normalized identifier: a regular one upper-cased, a quoted one exactly as written."""
    return name if quoted else name.upper()


@lru_cache(maxsize=4096)
def _reads_unquoted(name: str) -> bool:
    """Whether ``name`` written bare reads back as itself, unquoted, as a reference's second part (Ossie's rule)."""
    try:
        reference = sqlglot.parse_one(f"x.{name}", into=exp.Condition)
    except (SqlglotError, ValueError):
        return False
    parts = reference.parts if isinstance(reference, exp.Column) else []
    return (len(parts) == 2 and isinstance(parts[1], exp.Identifier) and not parts[1].quoted
            and parts[1].name == name)


def normalized_name(name: str) -> str:
    """Ossie's normalized form of a declared name (upstream ``declared_name``): upper-cased when readable unquoted
    as a reference's second part, else as written."""
    return name.upper() if _reads_unquoted(name) else name


def match_name(*, name: str, declared: Iterable[str], quoted: bool, exact: bool = False) -> Optional[str]:
    """The declared spelling ``name`` reaches: an exact match, else (unless ``exact``) the unique one equal up to case
    (unquoted) or by normalized form (quoted); several such matches raise ``AmbiguousReferenceError``."""
    names = list(dict.fromkeys(declared))
    if name in names:
        return name
    if exact:
        return None
    if quoted:
        return _unique(name=name, hits=[d for d in names if normalized_name(d) == name])
    folded = name.casefold()
    return _unique(name=name, hits=[d for d in names if d.casefold() == folded])


def match_path(*, parts: Sequence[str], declared: Iterable[Sequence[str]],
               quoted: Sequence[bool]) -> Optional[Tuple[str, ...]]:
    """``match_name`` for a declared path of segments, segment by segment: ``quoted[i]`` makes segment ``i`` exact,
    else normalized when no declared path matches with it exact."""
    paths = list(dict.fromkeys(tuple(d) for d in declared))
    wanted = tuple(parts)
    if wanted in paths:
        return wanted
    for normalized in (False, True):
        hits = [d for d in paths
                if _segments_match(parts=wanted, declared=d, quoted=quoted, normalized=normalized)]
        if hits:
            return _unique_path(parts=wanted, hits=hits)
    return None


def _unique_path(*, parts: Tuple[str, ...], hits: List[Tuple[str, ...]]) -> Optional[Tuple[str, ...]]:
    if len(hits) > 1:
        shown = sorted(".".join(spelled_name(p) for p in h) for h in hits)
        raise AmbiguousReferenceError(".".join(spelled_name(p) for p in parts), shown,
                                      suggestion="Quote the exact name: " + " or ".join(
                                          ".".join(quoted_name(p) for p in h) for h in sorted(hits)) + ".")
    return hits[0] if hits else None


def _segment_matches(*, part: str, declared: str, quoted: bool, normalized: bool) -> bool:
    if part == declared:
        return True
    if quoted:
        return normalized and normalized_name(declared) == part
    return part.casefold() == declared.casefold()


def _segments_match(*, parts: Sequence[str], declared: Sequence[str], quoted: Sequence[bool],
                    normalized: bool) -> bool:
    return len(parts) == len(declared) and all(
        _segment_matches(part=p, declared=d, quoted=i < len(quoted) and quoted[i], normalized=normalized)
        for i, (p, d) in enumerate(zip(parts, declared))
    )


def _unique(*, name: str, hits: List[str]) -> Optional[str]:
    if len(hits) > 1:
        raise AmbiguousReferenceError(
            name, hits, suggestion="Quote the exact name: " + " or ".join(quoted_name(h) for h in sorted(hits)) + ".",
        )
    return hits[0] if hits else None


#: How alike a written name and a candidate must be for a guess (difflib's ratio).
GUESS_CUTOFF = 0.6


def close_match(*, name: str, candidates: Iterable[str]) -> Optional[str]:
    """The candidate closest to ``name`` ignoring letter case, in its declared spelling; ``None`` below the cutoff."""
    by_folded: dict[str, str] = {}
    for candidate in candidates:
        by_folded.setdefault(candidate.casefold(), candidate)
    found = difflib.get_close_matches(word=name.casefold(), possibilities=list(by_folded), n=1, cutoff=GUESS_CUTOFF)
    return by_folded[found[0]] if found else None


def did_you_mean(*, name: str, candidates: Iterable[str],
                 spell: Callable[[str], str] = lambda guess: guess) -> Optional[str]:
    """``Did you mean '<guess>'?`` for ``close_match``'s guess, written by ``spell``; ``None`` without one."""
    guess = close_match(name=name, candidates=candidates)
    return f"Did you mean '{spell(guess)}'?" if guess is not None else None


def name_taken(name: str, taken: Iterable[str]) -> bool:
    """Whether ``name`` equals one of ``taken`` in any case (a dataset's names are one case-insensitive namespace)."""
    folded = name.casefold()
    return any(t.casefold() == folded for t in taken)


def folded_collisions(names: Iterable[str]) -> list[list[str]]:
    """Groups of distinct names equal up to case, each sorted."""
    groups: dict[str, list[str]] = {}
    for name in dict.fromkeys(names):
        groups.setdefault(name.casefold(), []).append(name)
    return [sorted(g) for g in groups.values() if len(g) > 1]


_WORD = re.compile(r"\w+")


def text_words(text: str) -> set[str]:
    """Every word of ``text``: a placeholder minted against them never equals one."""
    return set(_WORD.findall(text))


def element_alias(text: str) -> str:
    """``e``, else ``e2``, ``e3``, …: the first no word of ``text`` spells, without case — a list's element in a fix."""
    words = {w.casefold() for w in text_words(text)}
    return next(n for n in ("e", *(f"e{i}" for i in range(2, len(words) + 3))) if n not in words)


def begins_a_word(text: str) -> Callable[[str], bool]:
    """Whether a name begins a word of ``text``, without case: a prefix minted to avoid it begins none."""
    words = [w.casefold() for w in text_words(text)]

    def begins(name: str) -> bool:
        folded = name.casefold()
        return any(w.startswith(folded) for w in words)

    return begins
