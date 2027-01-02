"""The distinct projection of an untrusted to-one hop reads only the hop's own columns; a projection nested in another
inherits its grouping."""

from __future__ import annotations

import sqlglot
from sqlglot import exp

from slayer.sql.untrusted_projection import UNTRUSTED_HOP, mark_untrusted, project_untrusted_hops

SQL = ("SELECT c.name, COUNT(*) FROM orders AS o LEFT JOIN customers AS c ON o.cid = c.id "
       "WHERE EXISTS (SELECT 1 FROM flags AS c WHERE c.flag = 1) GROUP BY c.name")


def test_a_subquerys_own_alias_shadows_the_hop() -> None:
    """``flags AS c`` inside the ``EXISTS`` is not the joined ``customers AS c``: the filter stays outside."""
    statement = sqlglot.parse_one(SQL)
    assert isinstance(statement, exp.Select)
    mark_untrusted(statement.args["joins"][0].this)
    projected = project_untrusted_hops(statement)
    hop = projected.args["joins"][0].this
    assert isinstance(hop, exp.Subquery)
    assert [e.alias_or_name for e in hop.this.expressions] == ["id", "name"]
    assert not list(hop.find_all(exp.Exists))
    assert isinstance(projected.args["where"].this, exp.Exists)


# ``charges → plans`` (p) and ``plans → subs`` (s) are marked; ``statuses`` (st) is to-many beneath s. The filter
# reads outside the subtree, so ``st.status`` is a grouped read of p's projection.
_NESTED = ("SELECT st.flag AS flag, {other}SUM(c.amount) AS total FROM charges AS c "
           "LEFT JOIN plans AS p ON c.pid = p.id LEFT JOIN subs AS s ON p.sid = s.id "
           "LEFT JOIN statuses AS st ON s.id = st.sid{more_joins} "
           "WHERE st.status = 'active' OR c.id IS NULL GROUP BY st.flag{more_group}")
_RANKED = _NESTED.format(other="MAX(s.name) AS name, ", more_joins="", more_group="")
_DISTINCT = _NESTED.format(other="", more_joins="", more_group="")
_SIBLINGS = ("SELECT st.flag AS flag, tg.label AS label, MAX(s.name) AS name, MAX(pr.title) AS title, "
             "SUM(c.amount) AS total FROM charges AS c "
             "LEFT JOIN plans AS p ON c.pid = p.id LEFT JOIN subs AS s ON p.sid = s.id "
             "LEFT JOIN statuses AS st ON s.id = st.sid LEFT JOIN products AS pr ON p.prod_id = pr.id "
             "LEFT JOIN tags AS tg ON pr.id = tg.prod_id "
             "WHERE st.status = 'active' OR c.id IS NULL GROUP BY st.flag, tg.label")


def _projected(sql: str, *marked: str) -> exp.Select:
    """``sql`` after one call of :func:`project_untrusted_hops`, the joins aliased ``marked`` marked."""
    statement = sqlglot.parse_one(sql)
    assert isinstance(statement, exp.Select)
    for join in statement.args["joins"]:
        if join.this.alias_or_name in marked:
            mark_untrusted(join.this)
    return project_untrusted_hops(statement)


def _hop(statement: exp.Expr, alias: str) -> exp.Subquery:
    hops = [j.this for j in statement.find_all(exp.Join) if j.this.alias_or_name == alias]
    assert len(hops) == 1, f"{alias} is joined {len(hops)} times"
    assert isinstance(hops[0], exp.Subquery), f"{alias} is not read through a projection"
    return hops[0]


def _reads(node: exp.Expr, *nested: exp.Subquery) -> set[tuple[str, str]]:
    """The columns ``node`` reads outside the projections ``nested`` in it."""
    inner = {id(c) for n in nested for c in n.find_all(exp.Column)}
    return {(c.table, c.name) for c in node.find_all(exp.Column) if id(c) not in inner}


def _own_window(hop: exp.Subquery, *nested: exp.Subquery) -> exp.Window:
    """The rank window of ``hop``'s own projection, not of a projection ``nested`` in it."""
    inner = {id(w) for n in nested for w in n.find_all(exp.Window)}
    windows = [w for w in hop.find_all(exp.Window) if id(w) not in inner]
    assert len(windows) == 1
    return windows[0]


def _partition(window: exp.Window) -> set[tuple[str, str]]:
    return set().union(*(_reads(p) for p in window.args.get("partition_by") or []))


def _outputs(hop: exp.Subquery) -> set[str]:
    return {e.alias_or_name for e in hop.this.expressions}


def test_one_call_leaves_no_marked_join_at_any_depth() -> None:
    statement = _projected(_RANKED, "p", "s")
    assert [j.this.alias_or_name for j in statement.find_all(exp.Join) if j.this.meta.get(UNTRUSTED_HOP)] == []
    _hop(_hop(statement, "p"), "s")


def test_a_marked_join_inside_a_marked_derived_table_is_projected() -> None:
    statement = sqlglot.parse_one(
        "SELECT p.name, SUM(c.amount) FROM charges AS c LEFT JOIN "
        "(SELECT pl.id, pl.name, s.region FROM plans AS pl LEFT JOIN subs AS s ON pl.sid = s.id) AS p "
        "ON c.pid = p.id GROUP BY p.name")
    assert isinstance(statement, exp.Select)
    derived = statement.args["joins"][0].this
    mark_untrusted(derived)
    mark_untrusted(derived.this.args["joins"][0].this)
    projected = project_untrusted_hops(statement)
    assert [j.this.alias_or_name for j in projected.find_all(exp.Join) if j.this.meta.get(UNTRUSTED_HOP)] == []
    _hop(_hop(projected, "p"), "s")


def test_a_nested_rank_projection_groups_the_enclosing_grouped_reads() -> None:
    """``st.status`` and ``st.flag`` tell the enclosing body's rows apart, so the nested projection groups them."""
    statement = _projected(_RANKED, "p", "s")
    outer = _hop(statement, "p")
    nested = _hop(outer, "s")
    assert {("st", "status"), ("st", "flag")} <= _partition(_own_window(nested))
    assert ("s", "name") not in _partition(_own_window(nested))
    enclosing = _own_window(outer, nested)
    reads = _reads(enclosing)
    assert not {t for t, _ in reads} & {"st"}
    assert {n for t, n in reads if t == "s"} <= _outputs(nested)
    assert {n for t, n in _partition(enclosing) if t == "s"}, "the enclosing grouping reads the nested projection"
    assert {n for t, n in _reads(enclosing.args["order"]) if t == "s"}, "the enclosing order reads it too"


def test_a_nested_projection_under_a_distinct_body_groups_its_select_list() -> None:
    statement = _projected(_DISTINCT, "p", "s")
    outer = _hop(statement, "p")
    assert outer.this.args.get("distinct") is not None
    nested = _hop(outer, "s")
    assert nested.this.args.get("distinct") is not None
    assert ("st", "status") in set().union(*(_reads(e) for e in nested.this.expressions))
    assert not {t for t, _ in _reads(outer.this, nested)} & {"st"}


def test_sibling_nested_projections_both_inherit_the_grouping() -> None:
    statement = _projected(_SIBLINGS, "p", "s", "pr")
    outer = _hop(statement, "p")
    subs, products = _hop(outer, "s"), _hop(outer, "pr")
    assert {("st", "status"), ("st", "flag")} <= _partition(_own_window(subs))
    assert ("tg", "label") in _partition(_own_window(products))
    reads = _reads(_own_window(outer, subs, products))
    assert not {t for t, _ in reads} & {"st", "tg"}
    assert {n for t, n in reads if t == "s"} <= _outputs(subs)
    assert {n for t, n in reads if t == "pr"} <= _outputs(products)
