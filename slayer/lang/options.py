"""The ``WITH (…)`` extensions of a statement read into native query fields: settings, item metadata, ``EXTEND``."""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from slayer.core.errors import SlayerSqlOptionError
from slayer.core.syntax import Extend, ExtendMetric, ExtendRelationship, SqlOptions, option_key

#: A key's accepted value types and the native field it sets.
_Spec = Tuple[Tuple[type, ...], str]
_TEXT: Tuple[type, ...] = (str,)
_FLAG: Tuple[type, ...] = (bool,)
_MAP: Tuple[type, ...] = (dict,)
SETTINGS: Dict[str, _Spec] = {
    "name": (_TEXT, "name"), "ontology": (_TEXT, "ontology"), "main_time_dimension": (_TEXT, "main_time_dimension"),
    "whole_periods_only": (_FLAG, "whole_periods_only"),
    "distinct_dimension_values": (_FLAG, "distinct_dimension_values"),
    "to_many_handling": (_TEXT, "to_many_handling"), "time_zone": (_TEXT, "time_zone"),
    "variables": (_MAP, "variables"), "population_inferred": (_FLAG, "population_inferred"),
    "native_names": (_FLAG, "native_names"),
}
_LABEL: _Spec = (_TEXT, "label")
ITEM_KEYS: Dict[str, Dict[str, _Spec]] = {
    "dimension": {"label": _LABEL},
    "time dimension": {"label": _LABEL, "date_range": ((str, list), "date_range"), "dimension": (_FLAG, "dimension")},
    "metric": {"label": _LABEL, "description": (_TEXT, "description"), "type": (_TEXT, "datatype"),
               "meta": (_MAP, "meta")},
}
_METRIC_KEYS: Dict[str, _Spec] = {"expression": (_MAP, "expression"), **ITEM_KEYS["metric"]}
_RELATIONSHIP_KEYS: Dict[str, _Spec] = {
    "join_type": (_TEXT, "join_type"), "cardinality": (_TEXT, "cardinality"), "trusted": (_FLAG, "trusted"),
    "description": (_TEXT, "description"), "meta": (_MAP, "meta"),
}
_EXPRESSION_KEYS = ("sql", "nonportable_dialects", "dialects")  # `dialects`: deprecated, converted by the extension


def read_options(options: Optional[SqlOptions], *, keys: Mapping[str, _Spec], owner: str) -> Dict[str, Any]:
    """``options`` as native fields; refused for an empty ``WITH ()``, an unknown or repeated key, or a wrong value."""
    if options is None:
        return {}
    if not options.entries:
        raise SlayerSqlOptionError(key="()", owner=owner, reason="is empty: WITH (…) takes at least one key")
    out: Dict[str, Any] = {}
    seen: set[str] = set()
    for entry in options.entries:
        key = option_key(entry)
        if key not in keys:
            raise SlayerSqlOptionError(key=key, owner=owner, reason=f"is not a key here; it takes {', '.join(keys)}")
        if key in seen:
            raise SlayerSqlOptionError(key=key, owner=owner, reason="is given twice")
        seen.add(key)
        types, field = keys[key]
        value = entry.value
        if not isinstance(value, types) or (bool not in types and isinstance(value, bool)):
            wanted = " or ".join(_TYPE_NAMES[t] for t in types)
            raise SlayerSqlOptionError(key=key, owner=owner, reason=f"takes {wanted}, not {value!r}")
        out[field] = value
    return out


_TYPE_NAMES = {str: "a string", bool: "TRUE or FALSE", dict: "a map (k = v, …)", list: "a list […]"}


def read_settings(options: Optional[SqlOptions], *, top: bool) -> Tuple[Dict[str, Any], bool]:
    """A query's trailing settings as native fields, and whether it reads names natively."""
    settings = read_options(options, keys=SETTINGS, owner="the query's settings")
    if "name" in settings and not top:
        raise SlayerSqlOptionError(key="name", owner="a CTE's settings", reason="is not a key here; a CTE's name is "
                                                                                "its stage's name")
    native = bool(settings.pop("native_names", False))
    if "ontology" in settings and not native:
        raise SlayerSqlOptionError(key="ontology", owner="the query's settings",
                                   reason="is read only with native_names = TRUE: a concept query names concepts, "
                                          "which SQL scoping does not see")
    return settings, native


def read_extensions(extensions: Sequence[Extend]) -> List[Dict[str, Any]]:
    """``EXTEND`` entries as native ``extensions``; a dataset extended twice is refused."""
    out: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for extension in extensions:
        dataset = extension.dataset.name
        if dataset.casefold() in seen:
            raise SlayerSqlOptionError(key=dataset, owner="WITH EXTEND", reason="is extended twice in one query")
        seen.add(dataset.casefold())
        metrics = [_metric(e) for e in extension.entries if isinstance(e, ExtendMetric)]
        relationships = [_relationship(e) for e in extension.entries if isinstance(e, ExtendRelationship)]
        out.append({"dataset": dataset, **({"metrics": metrics} if metrics else {}),
                    **({"relationships": relationships} if relationships else {})})
    return out


def _metric(entry: ExtendMetric) -> Dict[str, Any]:
    owner = f"METRIC {entry.name.name}"
    fields = read_options(entry.options, keys=_METRIC_KEYS, owner=owner)
    expression = fields.pop("expression", None)
    if entry.expr is not None and expression is not None:
        raise SlayerSqlOptionError(key="expression", owner=owner, reason="is given beside AS <expression>; write one")
    if entry.expr is None and expression is None:
        raise SlayerSqlOptionError(key="expression", owner=owner, reason="is missing: write AS <expression>")
    if expression is not None and (not expression or set(expression) - set(_EXPRESSION_KEYS)):
        raise SlayerSqlOptionError(key="expression", owner=owner, reason="takes a map of sql, nonportable_dialects or both")
    return {"name": entry.name.name, "expression": entry.expr.text if entry.expr is not None else expression,
            **fields}


def _relationship(entry: ExtendRelationship) -> Dict[str, Any]:
    owner = f"RELATIONSHIP {entry.name.name if entry.name is not None else ''} TO {entry.to.name}"
    fields = read_options(entry.options, keys=_RELATIONSHIP_KEYS, owner=owner)
    named = {"name": entry.name.name} if entry.name is not None else {}
    return {**named, "to": entry.to.name, "from_columns": [c.name for c in entry.from_columns],
            "to_columns": [c.name for c in entry.to_columns], **fields}
