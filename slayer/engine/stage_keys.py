"""What a raw-row stage's derived keys rest on, read from its fields and the dataset it reads."""

from __future__ import annotations

from typing import Mapping, Optional, Sequence, Tuple

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset, is_key_set_unique
from slayer.core.scope import PassThrough, StageField
from slayer.core.stage_keys import KeyBasis
from slayer.core.time_zones import CIVIL

__all__ = ["cell_keys", "key_basis"]


def key_basis(*, fields: Sequence[StageField], root: Optional[SlayerDataset],
              datasets_by_name: Mapping[str, SlayerDataset]) -> Optional[KeyBasis]:
    """The basis of the keys a raw-row stage over ``root`` derives; ``None`` without a dataset to read."""
    if root is None:
        return None
    shown = {f.name: found for f in fields if (found := _shown(f, root=root)) is not None}
    if root.repetition is not None and root.joined_aliases:
        operands = {j.name: datasets_by_name.get(j.to) for j in root.relationships if j.name in root.joined_aliases}
        return KeyBasis(shown=shown, aliases=dict(root.repetition.keys), repetition=root.repetition,
                        upstream={a: d.key_basis for a, d in operands.items()
                                  if d is not None and d.key_basis is not None})
    upstream = {root.spelling: root.key_basis} if root.key_basis is not None else {}
    return KeyBasis(shown=shown, aliases={root.spelling: cell_keys(root)}, upstream=upstream)


def _shown(field: StageField, *, root: SlayerDataset) -> Optional[Tuple[str, str]]:
    """The ``(alias, field)`` of ``root`` public ``field`` shows unchanged, if any."""
    if field.hidden or field.pass_through is None:
        return None
    joined = root.repetition is not None and bool(root.joined_aliases)
    found = (_alias_source if joined else _own_source)(field.pass_through, root=root)
    if found is None or _converted(field, source=found[2]):
        return None
    return found[0], found[1]


def _alias_source(through: PassThrough, *, root: SlayerDataset) -> Optional[Tuple[str, str, DatasetField]]:
    """The alias, its field and the joined relation's field holding it, that a pass-through over joined ``root`` reads."""
    if len(through.path) != 1 or through.path[0].name not in root.joined_aliases:
        return None
    alias = through.path[0].name
    held = root.joined_columns[alias].fields.get(through.field)
    source = root.get_field(held, exact=True) if held is not None else None
    return None if source is None else (alias, through.field, source)


def _own_source(through: PassThrough, *, root: SlayerDataset) -> Optional[Tuple[str, str, DatasetField]]:
    """``root``'s spelling, its field's name and the field a pass-through of ``root``'s own field reads."""
    source = root.get_field(through.field) if not through.path else None
    return None if source is None else (root.spelling, source.name, source)


def cell_keys(dataset: SlayerDataset) -> Tuple[Tuple[Tuple[str, ...], bool], ...]:
    """``dataset``'s cell keys, each with whether it is trusted."""
    trusted = dataset.trusted_keys
    return tuple((tuple(k), is_key_set_unique(key_fields=k, unique_key_sets=trusted)) for k in dataset.cell_keys)


def _converted(field: StageField, *, source: DatasetField) -> bool:
    """Whether ``field`` reads timestamp ``source`` converted into another zone."""
    return source.datatype in (DataType.DATETIME, DataType.DATETIME_TZ) and \
        field.time_zone not in (None, CIVIL, source.time_zone)
