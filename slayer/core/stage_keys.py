"""The keys a raw-row stage derives (models/join-cardinality › Stage outputs carry their provable uniqueness), and
what stops a key it does not derive."""

from __future__ import annotations

import itertools
from typing import Dict, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict, PrivateAttr

from slayer.core.models import RowRepetition

__all__ = ["KeyBasis", "KeyLoss", "StageKey"]

#: Beyond this many aliases only the whole relation is tried as an identifying set.
_SUBSET_LIMIT = 12


class StageKey(BaseModel):
    """A key a stage derives: its ``fields``; ``trusted`` when every key it rests on is enforced or constructed."""

    model_config = ConfigDict(frozen=True)

    fields: Tuple[str, ...]
    trusted: bool = False


class KeyLoss(BaseModel):
    """What stops a stage deriving a key: a ``member`` it does not show unchanged; the join adding ``joined`` (its
    ``condition`` as written) that may repeat rows of ``alias``; or the dataset, stage or alias with no key; in
    ``stage``, an earlier stage, when that one loses it."""

    model_config = ConfigDict(frozen=True)

    member: Optional[str] = None
    alias: Optional[str] = None
    joined: Optional[str] = None
    condition: Optional[str] = None
    keyless: Optional[str] = None
    stage: Optional[str] = None

    @property
    def text(self) -> str:
        where = "its last stage" if self.stage is None else f"stage {self.stage!r}"
        if self.member is not None:
            return f"{where} does not show member {self.member!r} unchanged"
        if self.joined is not None:
            return (f"in {where}, the join adding {self.joined!r} ({self.condition}) may repeat rows of alias "
                    f"{self.alias!r}")
        return f"{self.keyless!r}, which {where} reads, has no key"


class KeyBasis(BaseModel):
    """What a raw-row stage's keys rest on: the source each public field shows unchanged, as ``(alias, field)``, each
    alias's cell keys with their trust, over a joined relation its joins (``None`` over one dataset or stage), and the
    basis of each alias that is a raw-row stage."""

    model_config = ConfigDict(frozen=True)

    shown: Dict[str, Tuple[str, str]]
    aliases: Dict[str, Tuple[Tuple[Tuple[str, ...], bool], ...]]
    repetition: Optional[RowRepetition] = None
    upstream: Dict[str, KeyBasis] = {}
    _keys: Tuple[StageKey, ...] = PrivateAttr(default=())

    def model_post_init(self, context: object, /) -> None:
        self._keys = self._derive()

    @property
    def keys(self) -> Tuple[StageKey, ...]:
        """For each smallest set of aliases identifying the rows, one cell key of each, every field shown."""
        return self._keys

    def _identifies(self, read: frozenset[str], *, trusted: bool = False) -> bool:
        if self.repetition is None:
            return read >= set(self.aliases)
        return self.repetition.identifies(read, trusted=trusted)

    def _identifying_sets(self) -> List[Tuple[str, ...]]:
        names = list(self.aliases)
        if len(names) > _SUBSET_LIMIT:
            return [tuple(names)] if self._identifies(frozenset(names)) else []
        found: List[Tuple[str, ...]] = []
        for size in range(1, len(names) + 1):
            for group in itertools.combinations(names, size):
                if not any(set(f) <= set(group) for f in found) and self._identifies(frozenset(group)):
                    found.append(group)
        return found

    def _derive(self) -> Tuple[StageKey, ...]:
        by_source: Dict[Tuple[str, str], str] = {}
        for name, source in self.shown.items():
            by_source.setdefault(source, name)
        out: Dict[frozenset[str], StageKey] = {}
        for group in self._identifying_sets():
            choices = [[(k, t) for k, t in self.aliases[a] if all((a, f) in by_source for f in k)] for a in group]
            proven = self._identifies(frozenset(group), trusted=True)
            for pick in itertools.product(*choices):
                fields = tuple(by_source[(a, f)] for a, (k, _) in zip(group, pick) for f in k)
                out.setdefault(frozenset(fields), StageKey(fields=fields, trusted=proven and all(t for _, t in pick)))
        # A key holding another is no smaller fact.
        return tuple(k for s, k in out.items() if not any(o < s for o in out))

    def loss(self, members: Sequence[str]) -> Optional[KeyLoss]:
        """What stops ``members`` being a key the stage derives; ``None`` when nothing more specific than that they
        cover no key."""
        unshown = next((m for m in members if m not in self.shown), None)
        if unshown is not None:
            return KeyLoss(member=unshown)
        read: Dict[str, List[str]] = {}
        for m in members:
            alias, field = self.shown[m]
            read.setdefault(alias, []).append(field)
        for alias, fields in read.items():
            if not any(set(k) <= set(fields) for k, _ in self.aliases[alias]):
                upstream = self._upstream_loss(alias, fields=fields)
                if upstream is not None or self.aliases[alias]:
                    return upstream
                return KeyLoss(keyless=alias)
        if self.repetition is None or self._identifies(frozenset(read)):
            return None
        rows = self.repetition.repeated(frozenset(read)) or self.repetition.kept_past(frozenset(read))
        return None if rows is None else KeyLoss(alias=rows.alias, joined=rows.joined, condition=rows.condition)

    def _upstream_loss(self, alias: str, *, fields: Sequence[str]) -> Optional[KeyLoss]:
        """What stops ``fields`` being a key of stage ``alias``, named at the stage that loses it."""
        basis = self.upstream.get(alias)
        loss = basis.loss(fields) if basis is not None else None
        return loss if loss is None or loss.stage is not None else loss.model_copy(update={"stage": alias})
