"""Flat-rename wrapper over a composed stage statement.

Shared by the multi-stage CTE chaining, the regroup producer attach and the
query-backed virtual-dataset wrap: output columns become the flat downstream
bind names, checked against the expected stage schema.
"""
from __future__ import annotations

from typing import List, Optional

from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.models import SlayerDataset
from slayer.sql.naming import STAGE_INNER_ALIAS, flat_name


def _select_source_names(select: exp.Select) -> set:
    """The relation names in ``select``'s own FROM / JOINs (not nested ones)."""
    names: set = set()
    frm = select.args.get("from_")
    if frm is not None and frm.this is not None:
        names |= _source_names(frm.this)
    for join in select.args.get("joins") or []:
        if join.this is not None:
            names |= _source_names(join.this)
    return names


def navigates_a_list(select: Expression) -> bool:
    """Whether ``select`` unnests a list by PartiQL navigation (Redshift ``FROM x.list AS e AT i``): as a derived
    table it then reads the FROM items before it."""
    if not isinstance(select, exp.Select):
        return False
    items = [select.args.get("from_"), *(select.args.get("joins") or [])]
    return any(item is not None and isinstance(item.this, exp.AtIndex) for item in items)


def _source_names(source: Expression) -> set:
    """A FROM item's name; a BigQuery ``UNNEST(…) AS x`` is named by its element alias ``x``."""
    alias = source.args.get("alias")
    if isinstance(source, exp.Unnest) and isinstance(alias, exp.TableAlias) and not alias.name:
        return {c.name for c in alias.columns}
    if isinstance(source, exp.Table) and alias is None:
        parts = [p.name for p in (source.args.get("catalog"), source.args.get("db"), source.this)
                 if isinstance(p, exp.Identifier)]
        return {".".join(parts[i:]) for i in range(len(parts))} | {source.alias_or_name}
    return {source.alias_or_name}


def _visible_source_names(select: exp.Select) -> set:
    """``select``'s own sources plus those of ancestor SELECTs reachable across
    expression-subquery boundaries — where SQL permits correlation (a semi-join
    EXISTS). A derived table hides its parent's own sources (siblings need
    LATERAL, or a list navigation) but keeps climbing, so one nested in an EXISTS
    sees the EXISTS's ancestors (the semi-join spine); a CTE stops the climb."""
    names: set = set(_select_source_names(select))
    node: Expression = select
    while True:
        parent = node.parent
        siblings_hidden = False
        while parent is not None and not isinstance(parent, exp.Select):
            if isinstance(parent, exp.CTE):
                return names
            if isinstance(parent, exp.Subquery) and isinstance(
                parent.parent, (exp.From, exp.Join),
            ) and not navigates_a_list(parent.this):
                siblings_hidden = True
            node = parent
            parent = node.parent
        if parent is None:
            return names
        if not siblings_hidden:
            names |= _select_source_names(parent)
        node = parent


def _dot_segments(node: Expression) -> Optional[List[str]]:
    """Identifier names along a (nested) ``Dot`` chain; ``None`` for anything else."""
    if isinstance(node, exp.Identifier):
        return [node.name]
    if isinstance(node, exp.Dot):
        left, right = _dot_segments(node.this), _dot_segments(node.expression)
        return None if left is None or right is None else left + right
    return None


def unmangle_dotted_table_refs(node: Expression) -> None:
    """Undo a BigQuery / T-SQL round-trip mis-parse of a hoisted statement.

    Re-parsing a dotted result-key column splits its dots across the column's
    qualifier slots: a bare ``\\`orders.region\\``` becomes ``table=orders,
    this=region`` and a CTE-qualified ``_base.\\`orders.region\\``` becomes
    ``db=_base, table=orders, this=region``. Generated table references are never
    schema-qualified and always name a real FROM source visible to the column's
    SELECT, so this repairs any column whose leading qualifier part is NOT such a
    source: that part (and the ones after it) are really dotted column-name
    segments. When the leading part IS a real source, only the parts after it
    fold back into the column. A no-op for every correctly-parsed AST.

    Visibility is the column's own SELECT plus correlation-legal ancestors
    (:func:`_visible_source_names`): a semi-join EXISTS — and the spine derived
    table nested in it — correlates to the producer body's root alias, which
    must not be folded; a wider scope would fold a dotted result key like
    ``\\`orders.region\\``` back into its qualifier whenever some OUTER query
    happens to have an ``orders`` source."""
    for col in node.find_all(exp.Column):
        new_col = _unmangled(col)
        if new_col is not None:
            col.replace(new_col)


def _unmangled(col: exp.Column) -> exp.Column | None:
    """``col`` with its split dotted name folded back, or ``None`` when it was parsed correctly."""
    prefix = [
        p for p in (col.args.get(k) for k in ("catalog", "db", "table"))
        if isinstance(p, exp.Identifier)
    ]
    # Four-plus segments overflow the qualifier slots into a Dot in ``this``.
    this_segments = _dot_segments(col.this)
    if not prefix or this_segments is None:
        return None
    select = col.parent_select
    sources = _visible_source_names(select) if select is not None else set()
    if len(prefix) > 1 and len(this_segments) == 1 and ".".join(p.name for p in prefix) in sources:
        return None  # a schema-qualified source's own column
    real_table = prefix[0] if prefix[0].name in sources else None
    segments = [p.name for p in prefix[1 if real_table is not None else 0:]] + this_segments
    if real_table is not None and len(segments) == 1:
        return None  # a plain <source>.<col> — nothing was split
    # Replace the node wholesale: clearing an existing column's ``table`` slot
    # leaves a dangling empty qualifier (`` ``.col ``) in this sqlglot.
    new_col = exp.Column(this=exp.to_identifier(".".join(segments), quoted=True))
    if real_table is not None:
        new_col.set("table", exp.to_identifier(real_table.name, quoted=real_table.quoted))
    return new_col


def build_flat_rename_wrapper(
    *,
    stage: str,
    source_relation: str,
    inner: exp.Select,
    expected_columns: List[str],
    dialect: str,
    population: Optional[SlayerDataset],
) -> exp.Select:
    """``SELECT <inner col> AS <flat name> ... FROM (<inner>) AS _stage_inner``, with ``inner``'s WITH hoisted.

    A flat name strips ``<source_relation>.`` (or a joined ``population``'s alias) and ``__``-flattens the rest
    (``orders.customers.region`` -> ``customers__region``); the produced names must
    equal ``expected_columns`` (a planner/generator divergence raises ``ValueError`` naming ``stage``).
    Names stay canonical: the statement's single finishing pass fits them for ``dialect``.
    """
    del dialect  # names are canonical here; fitting belongs to the finishing pass
    raw_names = inner.named_selects
    aliases = population.joined_aliases if population is not None else ()
    produced = [flat_name(name, strip_relation=source_relation, aliases=aliases) for name in raw_names]
    if sorted(produced) != sorted(expected_columns):
        raise ValueError(
            f"stage {stage!r}: rendered output columns "
            f"{produced!r} do not match the expected schema "
            f"{expected_columns!r}.",
        )
    with_ = inner.args.get("with_")
    if with_ is not None:
        inner.set("with_", None)
    select = exp.Select()
    for out_name, flat in zip(raw_names, produced):
        src = exp.Column(
            this=exp.to_identifier(out_name, quoted=True),
            table=exp.to_identifier(STAGE_INNER_ALIAS),
        )
        select = select.select(exp.alias_(src, exp.to_identifier(flat, quoted=True)))
    select = select.from_(
        exp.Subquery(
            this=inner,
            alias=exp.TableAlias(this=exp.to_identifier(STAGE_INNER_ALIAS)),
        ),
    )
    if with_ is not None:
        select.set("with_", with_)
    return select


__all__ = ["build_flat_rename_wrapper"]
