"""A LookML explore as a composite dataset: a ``base`` one for left and inner equality joins, a ``relation`` one for
the rest (``importers/lookml-import``)."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Literal

import sqlglot
from pydantic import BaseModel, Field
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.models import SlayerDataset
from slayer.core.names import name_taken
from slayer.core.query import render_probe_text
from slayer.lookml.expressions import Refused, portable
from slayer.lookml.filters import FilterRefused
from slayer.lookml.liquid import LiquidRefused, Templated, translate
from slayer.lookml.models import LookmlExplore
from slayer.lookml.refs import Ref, replace_refs
from slayer.lookml.report import LookmlImportReport, fragment
from slayer.lookml.views import CrossItem, Name, ViewBuild

_TO_ONE = ("many_to_one", "one_to_one")
_JOIN_TYPES: dict[str, Literal["left", "inner", "full", "cross"]] = {
    "left_outer": "left", "inner": "inner", "full_outer": "full", "cross": "cross"}
_CARDINALITIES = ("many_to_one", "one_to_one", "one_to_many", "many_to_many")
_REPORTED_KEYS = {
    "always_filter": ("unconverted", "it is a filter users can change, which SLayer does not apply by default; it "
                                     "is not applied"),
    "conditionally_filter": ("unconverted", "it is a filter users can change, which SLayer does not apply by "
                                            "default; it is not applied"),
    "aggregate_tables": ("info", "SLayer reads the explore's tables each time, so an aggregate table changes "
                                 "nothing"),
    "persist_for": ("info", "SLayer keeps no cache of the explore's results, so persistence changes nothing"),
    "persist_with": ("info", "SLayer keeps no cache of the explore's results, so persistence changes nothing"),
    "required_access_grants": ("unconverted", "it is a security rule, which was not converted: every user who can "
                                              "read the datasource reads the explore"),
}


class Member(BaseModel):
    """One join, or the base, as a composite member."""

    alias: str
    view: str
    dataset: str
    base: bool = False
    parent: str | None = None
    on: list[tuple[str, str]] = Field(default_factory=list)
    condition: str | None = None
    join_type: Literal["left", "inner", "full", "cross"] = "left"
    cardinality: str = "many_to_one"
    to_one: bool = True
    reads: list[str] = Field(default_factory=list)
    fields: list[str] = Field(default_factory=list)
    metrics: list[str] = Field(default_factory=list)


class OwnItem(BaseModel):
    """A field or metric of the composite itself."""

    kind: Literal["field", "metric"]
    name: str
    expression: str
    reads: list[str]
    view: str
    item: str
    presentation: dict[str, Any] = Field(default_factory=dict)


class ExplorePlan(BaseModel):
    """An explore planned as a composite, built once its members are stored."""

    explore: str
    model: str
    name: str
    file: str
    kind: Literal["base", "relation"] = "base"
    members: list[Member]
    own: list[OwnItem] = Field(default_factory=list)
    filters: list[tuple[str, list[str]]] = Field(default_factory=list)
    variables: dict[str, Any] = Field(default_factory=dict)
    always: list[str] = Field(default_factory=list)
    hidden: bool = False
    description: str | None = None
    label: str | None = None

    def member(self, alias: str) -> Member | None:
        return next((m for m in self.members if m.alias == alias), None)

    def _own_of(self, member: Member, local: str) -> OwnItem | None:
        return next((o for o in self.own if o.view == member.view and o.item == local and member.alias in o.reads),
                    None)

    def reads_of(self, field: str) -> set[str]:
        """The members LookML ``<alias>.<field>`` reads through the composite: its alias, and an own item's reads."""
        alias, _, local = field.rpartition(".")
        member = self.member(alias)
        own = self._own_of(member, local) if member is not None else None
        return {alias, *(own.reads if own is not None else ())}

    def dependents(self, aliases: set[str]) -> set[str]:
        """``aliases`` and every member joined from them, or reading them in its condition, transitively."""
        out = set(aliases)
        changed = True
        while changed:
            changed = False
            for member in self.members:
                if member.alias not in out and set(member.reads) & out:
                    out.add(member.alias)
                    changed = True
        return out

    def without(self, aliases: set[str]) -> "ExplorePlan":
        """The plan without ``aliases``, the members joined from them and the own items and filters reading them."""
        gone = self.dependents(aliases)
        return self.model_copy(update={
            "members": [m for m in self.members if m.alias not in gone],
            "own": [o for o in self.own if not set(o.reads) & gone],
            "filters": [f for f in self.filters if not set(f[1]) & gone]})

    def path(self, field: str, *, names: Callable[[str], Mapping[str, Name] | None]) -> tuple[str, str, str | None]:
        """``(kind, path, granularity)`` of LookML ``<alias>.<field>`` read through the composite."""
        alias, _, local = field.rpartition(".")
        member = self.member(alias)
        if member is None:
            raise Refused(f"{field!r} reads {alias!r}, which explore {self.explore!r} does not join")
        own = self._own_of(member, local)
        if own is not None:
            return ("metric" if own.kind == "metric" else "field"), f"{self.name}.{own.name}", None
        found = (names(member.dataset) or {}).get(local)
        if found is None:
            raise Refused(f"{field!r} is no field of view {member.view!r}")
        return found.kind, f"{self.name}.{alias}.{found.name}", found.granularity


class ExplorePlanner:
    """Plans one explore over the views of its model."""

    def __init__(self, explore: LookmlExplore, *, model: str, name: str, views: Mapping[str, ViewBuild],
                 report: LookmlImportReport, templated: Callable[[str, str | None, str], Templated | None]) -> None:
        self.explore = explore
        self.model = model
        self.name = name
        self.views = views
        self.report_to = report
        self.templated = templated
        self.members: dict[str, Member] = {}
        self.unusable: set[str] = set()

    def report(self, severity: Any, category: str, message: str, *, entry: dict[str, Any] | None = None,
               kind: str = "explore", field: str | None = None) -> None:
        self.report_to.add(severity, category, message, model=self.model, explore=self.explore.name, field=field,
                           dataset_name=self.name, file=self.explore.file, fragment=fragment(entry, kind=kind))

    # -- the whole -----------------------------------------------------------------------------------------------
    def plan(self) -> ExplorePlan | None:
        data = self.explore.data
        base_view = str(data.get("from") or data.get("view_name") or self.explore.name)
        base_alias = str(data.get("view_name") or self.explore.name)
        build = self.views.get(base_view)
        if build is None or build.dropped:
            self.report("dropped", "explore_dropped", f"Explore {self.explore.name!r} was not imported: its base view "
                        f"{base_view!r} did not import.", entry={"name": self.explore.name, "from": base_view})
            return None
        if data.get("sql_always_having"):
            self.report("dropped", "explore_dropped", f"Explore {self.explore.name!r} was not imported: its "
                        f"sql_always_having {data['sql_always_having']} filters on results, which a composite's "
                        f"rows cannot.", entry={"name": self.explore.name,
                                                "sql_always_having": data["sql_always_having"]})
            return None
        self._report_keys()
        self.members[base_alias] = Member(alias=base_alias, view=base_view, dataset=build.dataset_name, base=True)
        always = [str(a) for a in data.get("always_join") or []]
        relation = self._joins(always)
        plan = ExplorePlan(explore=self.explore.name, model=self.model, name=self.name, file=self.explore.file,
                           kind="relation" if relation else "base", members=list(self.members.values()),
                           always=always, hidden=str(data.get("hidden", "")).lower() == "yes",
                           description=data.get("description"), label=data.get("label"))
        self._exposure(plan)
        plan.own = self._own_items(plan)
        try:
            self._always_where(plan)
        except Refused as exc:
            self.report("dropped", "explore_dropped", f"Explore {self.explore.name!r} was not imported: its "
                        f"sql_always_where {data.get('sql_always_where')} {exc}.",
                        entry={"name": self.explore.name, "sql_always_where": data.get("sql_always_where")})
            return None
        return plan

    def _report_keys(self) -> None:
        data = self.explore.data
        for key, (severity, why) in _REPORTED_KEYS.items():
            if data.get(key):
                self.report(severity, key, f"Explore {self.explore.name!r} declares {key}: {why}.",
                            entry={"name": self.explore.name, key: data[key]})
        for rule in data.get("access_filters") or []:
            field = rule.get("field") if isinstance(rule, dict) else None
            self.report("unconverted", "access_filter", f"Explore {self.explore.name!r} declares access_filter on "
                        f"{field}: a row-level security rule, which was not converted; every user who can read the "
                        f"datasource reads every row.", entry={"name": self.explore.name, "access_filter": rule})

    # -- joins ---------------------------------------------------------------------------------------------------
    def _joins(self, always: list[str]) -> bool:
        """Every join that imports placed as a member; whether the explore is a ``relation`` composite."""
        joins = self.explore.named("joins")
        self.unusable = {str(j["name"]) for j in joins
                         if (b := self.views.get(str(j.get("from") or j["name"]))) is None or b.dropped}
        aliases = {next(iter(self.members))} | {str(j["name"]) for j in joins}
        pending: dict[str, tuple[dict[str, Any], _Condition]] = {}
        dropped: set[str] = set()
        for join in joins:
            try:
                pending[str(join["name"])] = (join, self._readable_join(join, aliases=aliases))
            except Refused as exc:
                dropped.add(str(join["name"]))
                self._drop_join(join, str(exc))
        relation = any(c.relation or str(j.get("type", "")) in ("full_outer", "cross") for j, c in pending.values())
        self._place_in_order(pending, dropped=dropped, always=always, relation=relation)
        return relation

    def _readable_join(self, join: dict[str, Any], *, aliases: set[str]) -> "_Condition":
        alias = str(join["name"])
        view = str(join.get("from") or alias)
        build = self.views.get(view)
        if build is None or build.dropped:
            raise Refused(f"its view {view!r} did not import")
        if join.get("sql_where"):
            raise Refused(f"its sql_where {join['sql_where']} filters the explore only when it is read")
        return self._condition(join, alias=alias, view=view, aliases=aliases)

    def _place_in_order(self, pending: dict[str, tuple[dict[str, Any], "_Condition"]], *, dropped: set[str],
                        always: list[str], relation: bool) -> None:
        """Each pending join placed once what it reads is; one behind a dropped join, or in a cycle, dropped."""
        placed = set(self.members)
        while pending:
            blocked = [a for a, (_, c) in pending.items() if set(c.reads) & dropped]
            for alias in blocked:
                join, cond = pending.pop(alias)
                dropped.add(alias)
                self._drop_join(join, f"it is joined from {', '.join(sorted(set(cond.reads) & dropped))}, which did "
                                      f"not import")
            if blocked:
                continue
            ready = [a for a, (_, c) in pending.items() if set(c.reads) <= placed]
            if not ready:
                for join, _ in pending.values():
                    self._drop_join(join, "its condition reads joins that form a cycle")
                return
            for alias in ready:
                join, cond = pending.pop(alias)
                self._place(join, alias=alias, cond=cond, always=alias in always, relation=relation)
                placed.add(alias)

    def _drop_join(self, join: dict[str, Any], reason: str) -> None:
        self.report("dropped", "join_dropped", f"Join {join['name']!r} of explore {self.explore.name!r} was not "
                    f"imported: {reason}.", entry=join, kind="join", field=str(join["name"]))

    def _place(self, join: dict[str, Any], *, alias: str, cond: "_Condition", always: bool, relation: bool) -> None:
        view = str(join.get("from") or alias)
        kind = str(join.get("type", "left_outer"))
        cardinality = str(join.get("relationship", "many_to_one"))
        if cardinality not in _CARDINALITIES:
            cardinality = "many_to_one"
        parents = [self.members[r] for r in cond.reads]
        to_one = cardinality in _TO_ONE and all(p.to_one for p in parents)
        join_type = _JOIN_TYPES.get(kind, "left")
        if join_type == "inner" and not always:
            join_type = "left"
        self.members[alias] = Member(alias=alias, view=view, dataset=self.views[view].dataset_name,
                                     parent=cond.parent, on=cond.pairs,
                                     condition=cond.text if relation else None, join_type=join_type,
                                     cardinality=cardinality, to_one=to_one, reads=list(cond.reads))
        if always:
            return
        if kind == "inner":
            self._adapted(join, "joined left: a row of the explore's base without a match reads NULL for "
                                f"{alias!r}, where Looker removes it from a query that reads {alias!r}")
        elif kind in ("full_outer", "cross") or cond.relation:
            what = {"full_outer": "full outer", "cross": "cross"}.get(kind, "non-equality")
            self._adapted(join, f"a {what} join, applied always, so the explore's rows are those of the joined "
                                f"relation whatever a query reads; Looker joins {alias!r} only into a query that "
                                f"reads it. Each measure still reads its own view's rows once")
        if not to_one:
            self.report("info", "to_many", f"Join {alias!r} of explore {self.explore.name!r} is to-many from the "
                        f"explore's rows, so its fields and measures are read as {self.name}.{alias}.<name> only, "
                        f"not as names of {self.name}.", entry=join, kind="join", field=alias)

    def _adapted(self, join: dict[str, Any], how: str) -> None:
        self.report("adapted", "query_free_join", f"Join {join['name']!r} of explore {self.explore.name!r} imports "
                    f"{how}.", entry=join, kind="join", field=str(join["name"]))

    def _condition(self, join: dict[str, Any], *, alias: str, view: str, aliases: set[str]) -> "_Condition":
        if join.get("foreign_key"):
            return self._foreign_key(join, view=view)
        if str(join.get("type", "")) == "cross":
            base = next(iter(self.members))
            return _Condition(parent=base, reads=[base], relation=True)
        sql = join.get("sql_on")
        if not sql:
            raise Refused("it has no sql_on and no foreign_key")
        markers: dict[str, tuple[str, str]] = {}
        text = replace_refs(str(sql), lambda found: _join_marker(found, aliases=aliases, markers=markers))
        try:
            tree = sqlglot.parse_one(render_probe_text(text))
        except (SqlglotError, ValueError) as exc:
            raise Refused(f"its condition {sql} does not parse ({type(exc).__name__})") from exc
        fields = {marker: self._join_field(owner, name, alias=alias, view=view)
                  for marker, (owner, name) in markers.items()}
        reads = sorted({owner for owner, _ in fields.values() if owner != alias})
        pairs = _equalities(tree, fields=fields, alias=alias)
        if pairs is not None and len(reads) == 1:
            return _Condition(parent=reads[0], reads=reads, pairs=pairs)
        for column in tree.find_all(exp.Column):
            if column.name in fields:
                owner, name = fields[column.name]
                column.replace(exp.column(name, table=owner))
        rendered = tree.sql()
        if (problem := portable(rendered)) is not None:
            raise Refused(f"its condition {sql} does not read as SQL every database runs ({problem})")
        base = next(iter(self.members))
        return _Condition(parent=reads[0] if reads else base, reads=reads or [base], relation=True, text=rendered)

    def _join_field(self, owner: str, name: str, *, alias: str, view: str) -> tuple[str, str]:
        """``(member, field)`` a join condition's ``${owner.name}`` reads."""
        if owner != alias and owner in self.unusable:
            raise Refused(f"it is joined from {owner!r}, which did not import")
        if owner == alias:
            member_view = view
        else:
            member_view = self.members[owner].view if owner in self.members else self._join_view(owner)
        found = (self.views[member_view].names if member_view in self.views else {}).get(name)
        if found is None or found.kind != "field":
            raise Refused(f"its condition reads {owner}.{name}, which is no dimension of view {member_view!r}")
        return owner, found.name

    def _join_view(self, alias: str) -> str:
        join = next((j for j in self.explore.named("joins") if j["name"] == alias), {})
        return str(join.get("from") or alias)

    def _foreign_key(self, join: dict[str, Any], *, view: str) -> "_Condition":
        owner, _, key = str(join["foreign_key"]).rpartition(".")
        parent = owner or next(iter(self.members))
        parent_member = self.members.get(parent)
        if parent_member is None:
            raise Refused(f"its foreign_key {join['foreign_key']!r} reads {parent!r}, which is not joined before it")
        found = self.views[parent_member.view].names.get(key)
        target = self.views[view].primary_key
        if found is None or found.kind != "field":
            raise Refused(f"its foreign_key {key!r} is no dimension of view {parent_member.view!r}")
        if target is None:
            raise Refused(f"view {view!r} has no primary key for its foreign_key to match")
        return _Condition(parent=parent, reads=[parent], pairs=[(found.name, target)])

    # -- what members expose -------------------------------------------------------------------------------------
    def _exposure(self, plan: ExplorePlan) -> None:
        universe = {m.alias: self._names_of(m.view) for m in plan.members}
        explore_fields = self.explore.get("fields")
        allowed = {a: set(u) for a, u in universe.items()} if explore_fields is None else \
            self._fields_list(explore_fields, universe=universe, scope=None)
        for join in self.explore.named("joins"):
            alias = str(join["name"])
            if alias in allowed and join.get("fields") is not None:
                narrowed = self._fields_list(join["fields"], universe=universe, scope=alias)
                allowed[alias] &= narrowed.get(alias, set())
        for member in plan.members:
            names = self.views[member.view].names
            chosen = [names[n] for n in sorted(allowed.get(member.alias, set()), key=list(names).index) if n in names]
            member.fields = list(dict.fromkeys(n.name for n in chosen if n.kind in ("field", "bucket")))
            member.metrics = list(dict.fromkeys(n.name for n in chosen if n.kind == "metric"))

    def _names_of(self, view: str) -> set[str]:
        return set(self.views[view].names)

    def _fields_list(self, entries: list[Any], *, universe: Mapping[str, set[str]],
                     scope: str | None) -> dict[str, set[str]]:
        include: dict[str, set[str]] = {a: set() for a in universe}
        exclude: dict[str, set[str]] = {a: set() for a in universe}
        for raw in entries:
            text = str(raw).strip()
            negated = text.startswith("-")
            body = text[1:] if negated else text
            found = self._entry(body, universe=universe, scope=scope)
            if found is None:
                self.report("info", "fields", f"Explore {self.explore.name!r} lists {text!r} in fields:, which names "
                            f"no field or set; it is ignored.", entry={"name": self.explore.name, "fields": entries})
                continue
            target = exclude if negated else include
            for alias, names in found.items():
                target[alias] |= names
        return {a: include[a] - exclude[a] for a in universe}

    def _entry(self, body: str, *, universe: Mapping[str, set[str]], scope: str | None) -> dict[str, set[str]] | None:
        if body == "ALL_FIELDS*":
            return {a: set(u) for a, u in universe.items()}
        alias, _, local = body.rpartition(".")
        if not alias:
            if scope is None:
                if body.endswith("*") and body[:-1] in universe:
                    return {body[:-1]: set(universe[body[:-1]])}
                return None
            alias = scope
        if alias not in universe:
            return None
        view = self.views[self.members[alias].view] if alias in self.members else None
        if view is None:
            return None
        if local.endswith("*"):
            expanded = _set_fields(view, local[:-1])
            return {alias: expanded} if expanded is not None else None
        names = _expanded_name(view, local)
        return {alias: names} if names else None

    # -- own fields and metrics ----------------------------------------------------------------------------------
    def _own_items(self, plan: ExplorePlan) -> list[OwnItem]:
        out: list[OwnItem] = []
        taken: set[str] = set()
        for member in plan.members:
            build = self.views[member.view]
            if plan.members.index(member) != next(i for i, m in enumerate(plan.members) if m.view == member.view):
                continue
            for item in build.cross:
                try:
                    own = self._own_item(plan, member, build, item)
                except Refused as exc:
                    self.report("dropped", "cross_view", f"{item.kind.capitalize()} {member.view}.{item.name} was "
                                f"not imported on explore {self.explore.name!r}: {exc}.", entry=item.entry,
                                kind=item.kind, field=item.name)
                    continue
                own.name = _free(own.name, taken)
                taken.add(own.name)
                out.append(own)
        return out

    def _own_item(self, plan: ExplorePlan, member: Member, build: ViewBuild, item: CrossItem) -> OwnItem:
        aliases = {}
        for view in item.reads:
            other = next((m for m in plan.members if m.alias == view), None) or \
                next((m for m in plan.members if m.view == view), None)
            if other is None:
                raise Refused(f"it reads view {view!r}, which the explore does not join")
            aliases[view] = other
        many = sorted(m.alias for m in [member, *aliases.values()] if not m.to_one)
        if many:
            raise Refused(f"it reads {', '.join(many)}, which is to-many from the explore's rows")
        translate_ref = _Translator(plan=plan, own=member, build=build, aliases=aliases, views=self.views)
        entry = item.entry
        name = f"{member.alias}_{item.name}"
        reads = sorted({member.alias, *(m.alias for m in aliases.values())})
        presentation = {k: v for k, v in (("label", entry.get("label")), ("description", entry.get("description")))
                        if v}
        if item.kind == "dimension":
            if entry.get("type") in ("tier", "location", "distance") or "case" in entry:
                raise Refused(f"a {entry.get('type', 'case')} dimension reading another view has no form on an "
                              f"explore")
            text = translate_ref.expression(str(entry.get("sql") or ""))
            if entry.get("type") == "yesno":
                text = f"CASE WHEN {text} THEN TRUE ELSE FALSE END"
            return OwnItem(kind="field", name=name, expression=text, reads=reads, view=member.view, item=item.name,
                           presentation=presentation)
        return OwnItem(kind="metric", name=name, expression=translate_ref.measure(entry), reads=reads,
                       view=member.view, item=item.name, presentation=presentation)

    # -- always-applied filters ----------------------------------------------------------------------------------
    def _always_where(self, plan: ExplorePlan) -> None:
        sql = self.explore.get("sql_always_where")
        if not sql:
            return
        base = plan.members[0].alias

        def lookup(view: str | None, name: str) -> Templated | None:
            member = plan.member(view or base)
            return self.templated(member.view if member else (view or base), view, name)

        try:
            translated = translate(str(sql), place="filter", lookup=lookup)
        except LiquidRefused as exc:
            raise Refused(f"holds Liquid with no SLayer form ({exc})") from exc
        reads: set[str] = set()
        text = replace_refs(translated.text, lambda found: self._filter_ref(found, plan=plan, reads=reads))
        for variable in translated.variables:
            if variable.default is not None:
                plan.variables[variable.name] = variable.default
        if portable(text) is None:
            plan.filters.append((text, sorted(reads)))
            return
        if len(reads) != 1 or translated.variables:
            raise Refused("is not SQL every database runs, and reads more than one view or a variable")
        (owner,) = reads
        member = plan.member(owner)
        assert member is not None
        build = self.views[member.view]
        local = replace_refs(str(sql), lambda r: "${" + r.name + "}")
        carrier = build.add_carrier(self.explore.name, build.expand(local))
        member.fields.append(carrier)
        plan.filters.append((f"{owner}.{carrier}", [owner]))

    def _filter_ref(self, found: Ref, *, plan: ExplorePlan, reads: set[str]) -> str:
        """An always-applied filter's ``${view.field}`` as the member path it reads."""
        owner = found.view or plan.members[0].alias
        member = plan.member(owner)
        if found.kind != "field" or member is None:
            raise Refused(f"reads {found.text}, which is no field of a joined view")
        name = self.views[member.view].names.get(found.name)
        if name is None or name.kind != "field":
            raise Refused(f"reads {found.text}, which is no dimension of view {member.view!r}")
        reads.add(owner)
        return f"{owner}.{name.name}"


class _Condition(BaseModel):
    parent: str
    reads: list[str]
    pairs: list[tuple[str, str]] = Field(default_factory=list)
    relation: bool = False
    text: str | None = None


def _join_marker(found: Ref, *, aliases: set[str], markers: dict[str, tuple[str, str]]) -> str:
    """A join condition's ``${view.field}`` as a marker column, recorded in ``markers``."""
    if found.kind != "field" or found.view is None:
        raise Refused(f"its condition reads {found.text}, which is no field of a joined view")
    if found.view not in aliases:
        raise Refused(f"its condition reads {found.text}, a view the explore does not join")
    marker = f"lkml_join_{len(markers)}__"
    markers[marker] = (found.view, found.name)
    return marker


def _conjuncts(tree: exp.Expr) -> list[exp.Expr]:
    """The terms ``tree`` joins with ``AND``, parentheses unwrapped."""
    out: list[exp.Expr] = []
    stack = [tree]
    while stack:
        node = stack.pop()
        if isinstance(node, exp.And):
            stack += [node.expression, node.this]
        elif isinstance(node, exp.Paren):
            stack.append(node.this)
        else:
            out.append(node)
    return out


def _equality(node: exp.Expr, *, fields: Mapping[str, tuple[str, str]], alias: str) -> tuple[str, str] | None:
    """``(parent field, member field)`` of one equality between ``alias`` and one other member, else ``None``."""
    if not (isinstance(node, exp.EQ) and isinstance(node.this, exp.Column) and isinstance(node.expression, exp.Column)):
        return None
    sides = [fields.get(node.this.name), fields.get(node.expression.name)]
    mine = [s for s in sides if s is not None and s[0] == alias]
    other = [s for s in sides if s is not None and s[0] != alias]
    if None in sides or len(mine) != 1 or len(other) != 1:
        return None
    return other[0][1], mine[0][1]


def _equalities(tree: exp.Expr, *, fields: Mapping[str, tuple[str, str]],
                alias: str) -> list[tuple[str, str]] | None:
    """The ``(parent field, member field)`` pairs of a conjunction of equalities, else ``None``."""
    pairs = [_equality(node, fields=fields, alias=alias) for node in _conjuncts(tree)]
    return None if any(p is None for p in pairs) else [p for p in pairs if p is not None]


def _set_fields(view: ViewBuild, name: str, *, stack: tuple[str, ...] = ()) -> set[str] | None:
    """The LookML names set ``name`` of ``view`` lists, sets inside it included; ``None`` for no such set."""
    if name == view.view.name:
        return set(view.names)
    found = next((s for s in view.view.named("sets") if s["name"] == name), None)
    if found is None or name in stack:
        return None
    out: set[str] = set()
    for raw in found.get("fields") or []:
        text = str(raw).strip()
        negated = text.startswith("-")
        body = text[1:] if negated else text
        _, _, local = body.rpartition(".")
        names = _set_fields(view, local[:-1], stack=(*stack, name)) if local.endswith("*") else \
            _expanded_name(view, local)
        if names:
            out = out - names if negated else out | names
    return out


def _expanded_name(view: ViewBuild, local: str) -> set[str]:
    if local in view.names:
        return {local}
    return {n for n, (group, _) in view.timeframe_of.items() if group == local and n in view.names}


def _free(name: str, taken: set[str]) -> str:
    out, n = name, 2
    while name_taken(out, taken):
        out, n = f"{name}_{n}", n + 1
    return out


class _Translator:
    """LookML SQL of a field reading other views, as an expression over the composite's members."""

    def __init__(self, *, plan: ExplorePlan, own: Member, build: ViewBuild, aliases: Mapping[str, Member],
                 views: Mapping[str, ViewBuild]) -> None:
        self.plan = plan
        self.own = own
        self.build = build
        self.aliases = aliases
        self.views = views

    def _name(self, found: Ref, *, metric: bool | None, stack: tuple[str, ...] = ()) -> str:
        if found.kind == "table":
            raise Refused("it reads ${TABLE}, which a composite's own field cannot")
        crossed = next((c for c in self.build.cross if c.name == found.name), None) \
            if found.view in (None, self.own.view) else None
        if crossed is not None:
            return self._inlined(crossed, stack=stack)
        member = self.aliases.get(found.view) if found.view not in (None, self.own.view) else self.own
        if member is None:
            raise Refused(f"it reads {found.text}, a view the explore does not join")
        name = self.views[member.view].names.get(found.name)
        if name is None:
            raise Refused(f"it reads {found.text}, which is no field of view {member.view!r}")
        if name.kind == "bucket":
            raise Refused(f"it reads the timeframe {found.text}, which has no form every database runs")
        if metric is not None and (name.kind == "metric") != metric:
            found_kind, wanted = ("measure" if name.kind == "metric" else "dimension"), ("measure" if metric else
                                                                                          "dimension")
            raise Refused(f"it reads {found.text}, a {found_kind}, where Looker reads a {wanted}")
        return f"{member.alias}.{name.name}"

    def _inlined(self, crossed: CrossItem, *, stack: tuple[str, ...]) -> str:
        """Another field of the own view that reads other views, inlined."""
        if crossed.name in stack:
            raise Refused(f"its references form a cycle through {crossed.name!r}")
        inner = (*stack, crossed.name)
        if crossed.kind == "dimension":
            return f"({self.expression(str(crossed.entry.get('sql') or ''), stack=inner)})"
        return f"({self.measure(crossed.entry, stack=inner)})"

    def expression(self, sql: str, *, metric: bool | None = False, stack: tuple[str, ...] = ()) -> str:
        if not sql.strip():
            raise Refused("it has no sql")
        text = replace_refs(sql, lambda r: self._name(r, metric=metric, stack=stack))
        if (problem := portable(text)) is not None:
            raise Refused(f"its SQL does not read as SQL every database runs ({problem})")
        return text

    def measure(self, entry: dict[str, Any], *, stack: tuple[str, ...] = ()) -> str:
        kind = str(entry.get("type", "count"))
        aggregations = {"count_distinct": "count_distinct", "sum": "sum", "average": "avg", "min": "min",
                        "max": "max", "median": "median"}
        if kind in ("number", "string", "date", "yesno"):
            return self.expression(str(entry.get("sql") or ""), metric=None, stack=stack)
        cond = self._conditions(entry)
        if kind == "count":
            return self._count(cond)
        if kind not in aggregations:
            raise Refused(f"a {kind} measure reading another view has no form on an explore")
        operand = self.expression(str(entry.get("sql") or ""), metric=False, stack=stack)
        return f"{aggregations[kind]}(CASE WHEN {cond} THEN {operand} END)" if cond else \
            f"{aggregations[kind]}({operand})"

    def _count(self, cond: str | None) -> str:
        """A count of the own view's rows (its distinct keys, as Looker counts) where ``cond`` holds."""
        key = self.build.primary_key
        if key is None:
            return f"count(CASE WHEN {cond} THEN 1 END)" if cond else f"count({self.own.alias}.*)"
        value = f"{self.own.alias}.{key}"
        return f"count_distinct(CASE WHEN {cond} THEN {value} END)" if cond else f"count_distinct({value})"

    def _conditions(self, entry: dict[str, Any]) -> str | None:
        parts = []
        for pair in entry.get("filters") or []:
            field, value = str(pair.get("field", "")), str(pair.get("value", ""))
            view, _, local = field.rpartition(".")
            member = self.aliases.get(view) if view not in ("", self.own.view) else self.own
            if member is None:
                raise Refused(f"it filters on {field!r}, a view the explore does not join")
            name = self.views[member.view].names.get(local)
            if name is None or name.kind == "metric":
                raise Refused(f"it filters on {field!r}, no dimension of view {member.view!r}")
            try:
                parts.append(name.condition(value, path=f"{member.alias}.{name.name}"))
            except FilterRefused as exc:
                raise Refused(f"its filter value {value!r} on {field} has no SLayer form: {exc}") from exc
        return " AND ".join(parts) if parts else None


def build_composite(plan: ExplorePlan, *, stored: Mapping[str, SlayerDataset], data_source: str,
                    report: Callable[..., None], hidden: bool | None = None) -> SlayerDataset | None:
    """The composite ``plan`` describes over the member datasets in ``stored``; ``None`` when its base is missing."""
    missing = {m.alias for m in plan.members if m.dataset not in stored}
    if plan.members[0].alias in missing:
        return None
    for alias in sorted(plan.dependents(missing) - {plan.members[0].alias}, key=[m.alias for m in plan.members].index):
        report("dropped", "join_dropped", f"Join {alias!r} of explore {plan.explore!r} was not imported: its view or "
               f"a join it is joined from did not import.", field=alias)
    plan = plan.without(missing)
    entries = _member_entries(plan, stored=stored, report=report)
    composite = _base_definition(plan, entries) if plan.kind == "base" else _relation_definition(plan, entries)
    meta = {"label": plan.label} if plan.label else None
    return SlayerDataset.model_validate({
        "name": plan.name, "data_source": data_source, "composite": composite,
        "hidden": plan.hidden if hidden is None else hidden, "description": plan.description, "meta": meta,
        "fields": [{"name": o.name, "expression": o.expression, **o.presentation} for o in plan.own
                   if o.kind == "field"],
        "metrics": [{"name": o.name, "expression": o.expression, **o.presentation} for o in plan.own
                    if o.kind == "metric"],
        "filters": [text for text, _ in plan.filters], "query_variables": dict(plan.variables)})


def _member_entries(plan: ExplorePlan, *, stored: Mapping[str, SlayerDataset],
                    report: Callable[..., None]) -> list[dict[str, Any]]:
    """Each member's dataset, alias, what it exposes of what its dataset holds, and its flat names' prefix."""
    taken = {o.name for o in plan.own}
    entries: list[dict[str, Any]] = []
    for member in plan.members:
        dataset = stored[member.dataset]
        fields = [f for f in member.fields if dataset.get_field(f) is not None]
        metrics = [m for m in member.metrics if any(x.name == m for x in dataset.metrics)]
        entry: dict[str, Any] = {"dataset": member.dataset, "alias": member.alias, "fields": fields, "metrics": metrics}
        if member.to_one:
            prefix = _prefix(member.alias, [*fields, *metrics], taken=taken, report=report, plan=plan)
            entry["flatten"] = {"prefix": prefix}
            taken |= {prefix + n for n in [*fields, *metrics]}
        entries.append(entry)
    return entries


def _base_definition(plan: ExplorePlan, entries: list[dict[str, Any]]) -> dict[str, Any]:
    base, *rest = entries
    for member, entry in zip(plan.members[1:], rest):
        entry["on"] = dict(member.on)
        if member.parent is not None and member.parent != plan.members[0].alias:
            entry["from"] = member.parent
        if member.join_type == "inner":
            entry["type"] = "inner"
        entry["cardinality"] = member.cardinality
    return {"base": base, "members": rest}


def _relation_definition(plan: ExplorePlan, entries: list[dict[str, Any]]) -> dict[str, Any]:
    joins = []
    for member in plan.members[1:]:
        join: dict[str, Any] = {"type": member.join_type, "dataset": member.dataset, "alias": member.alias}
        if member.join_type != "cross":
            join["on"] = member.condition or " AND ".join(f"{member.parent}.{p} = {member.alias}.{m}"
                                                          for p, m in member.on)
        joins.append(join)
    first = plan.members[0]
    return {"relation": {"dataset": first.dataset, "alias": first.alias, "joins": joins},
            "members": [{k: v for k, v in e.items() if k != "dataset"} for e in entries]}


def _prefix(alias: str, names: list[str], *, taken: set[str], report: Callable[..., None], plan: ExplorePlan) -> str:
    prefix, n = f"{alias}_", 2
    while any(name_taken(prefix + name, taken) for name in names):
        prefix, n = f"{alias}_{n}_", n + 1
    if prefix != f"{alias}_":
        met = sorted(f"{alias}_{name}" for name in names if name_taken(f"{alias}_{name}", taken))
        report("info", "flat_names", f"Member {alias!r} of explore {plan.explore!r} names its fields {prefix}<name> "
               f"on the composite: {', '.join(met)} is already a name of it.", field=alias)
    return prefix
