"""Export, re-import, document-navigation and result-comparison helpers for the Ossie export tests."""

from __future__ import annotations

import importlib
import json
import math
import re
from collections.abc import Iterator
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import jsonschema
import sqlalchemy as sa
import sqlglot
import yaml
from pydantic import BaseModel

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ingest_report import ConversionResult, ConversionWarning
from slayer.sql.ossie_dialects import OSSIE_SQL, Candidate, field_translation, read, render
from slayer.osi.exporter import OsiExportResult, export_osi
from slayer.core.ossie_expression import OSIExpression
from slayer.sql.ossie_source import parse_source
from slayer.database import engine_factory
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import disposable_engine
from tests._osi_export_fixtures import DATASOURCE, EXPORT_DDL
from tests._osi_helpers import SCHEMA_PATH, db_url, seed_db

SLAYER = "SLAYER"


class Env(BaseModel):
    """A seeded database and a storage directory holding its datasource."""

    db: Path
    store: Path
    dialect: str
    datasource: str = DATASOURCE

    @property
    def config(self) -> DatasourceConfig:
        return DatasourceConfig(name=self.datasource, type=self.dialect, database=str(self.db))


async def make_env(directory: Path, *, dialect: str = "duckdb", statements: list[str] | None = None,
                   datasource: str = DATASOURCE, description: str | None = None) -> Env:
    directory.mkdir(parents=True, exist_ok=True)
    db = seed_db(directory=directory, dialect=dialect, statements=EXPORT_DDL if statements is None else statements)
    env = Env(db=db, store=directory / "store", dialect=dialect, datasource=datasource)
    await YAMLStorage(base_dir=str(env.store)).save_datasource(
        env.config.model_copy(update={"description": description}))
    return env


async def fresh_store(env: Env, name: str) -> Env:
    """``env``'s database with an empty storage directory ``name`` next to it."""
    other = env.model_copy(update={"store": env.store.parent / name})
    original = await YAMLStorage(base_dir=str(env.store)).get_datasource(env.datasource)
    await YAMLStorage(base_dir=str(other.store)).save_datasource(original or env.config)
    return other


def _engine(env: Env) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=YAMLStorage(base_dir=str(env.store)))


def _close(engine: SlayerQueryEngine, env: Env) -> None:
    engine.close()
    engine_factory.invalidate_engine(env.config)


async def save(env: Env, *datasets: SlayerDataset) -> None:
    """Save ``datasets`` through the engine, validating each."""
    engine = _engine(env)
    try:
        for model in datasets:
            await engine.save_dataset(model.model_copy(update={"data_source": env.datasource}))
    finally:
        _close(engine, env)


async def export(env: Env, *, datasets: list[str] | None = None, extensions: bool = True) -> OsiExportResult:
    engine = _engine(env)
    try:
        return await export_osi(engine=engine, datasource=env.datasource, datasets=datasets, extensions=extensions)
    finally:
        _close(engine, env)


async def export_datasets(env: Env, *datasets: SlayerDataset, extensions: bool = True,
                        subset: list[str] | None = None) -> OsiExportResult:
    await save(env, *datasets)
    return await export(env, datasets=subset, extensions=extensions)


def export_text(source: dict[str, Any] | OsiExportResult) -> str:
    """The export's exact text when it carries one, else the document dumped."""
    text = getattr(source, "text", None)
    if isinstance(text, str):
        return text
    return doc_text(source.document if isinstance(source, OsiExportResult) else source)


async def reimport(env: Env, document: dict[str, Any] | OsiExportResult, *,
                   name: str = "reimported") -> tuple[Env, Any]:
    """Natively import ``document`` into a fresh store over ``env``'s database; return it and the import result."""
    target = await fresh_store(env, name)
    path = target.store.parent / f"{name}.osi.yaml"
    path.write_text(export_text(document), encoding="utf-8")
    engine = _engine(target)
    try:
        result = await importlib.import_module("slayer.osi.importer").import_osi(
            storage=engine.storage, path=path, data_source=env.datasource, engine=engine)
    finally:
        _close(engine, target)
    return target, result


async def stored(env: Env, name: str) -> SlayerDataset:
    model = await YAMLStorage(base_dir=str(env.store)).get_dataset(name, data_source=env.datasource)
    assert model is not None, f"dataset {name!r} not in {env.store}"
    return model


async def rows(env: Env, payload: dict[str, Any] | str) -> list[dict[str, Any]]:
    engine = _engine(env)
    try:
        return (await engine.execute(payload)).data
    finally:
        _close(engine, env)


def run_sql(env: Env, sql: str) -> list[tuple[Any, ...]]:
    with disposable_engine(db_url(path=env.db, dialect=env.dialect)) as engine, engine.connect() as conn:
        return [tuple(r) for r in conn.execute(sa.text(sql))]


# ─────────────────────────── document navigation ───────────────────────────

def validate(document: dict[str, Any]) -> None:
    jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))).validate(document)


def dataset_names(document: dict[str, Any]) -> list[str]:
    return [d["name"] for d in document["datasets"]]


def dataset(document: dict[str, Any], name: str) -> dict[str, Any]:
    hits = [d for d in document["datasets"] if d["name"] == name]
    assert len(hits) == 1, f"dataset {name!r}: {dataset_names(document)}"
    return hits[0]


def field(ds: dict[str, Any], name: str) -> dict[str, Any] | None:
    return next((x for x in ds.get("fields") or [] if x["name"] == name), None)


def metric(container: dict[str, Any], name: str) -> dict[str, Any] | None:
    return next((x for x in container.get("metrics") or [] if x["name"] == name), None)


def all_metrics(document: dict[str, Any]) -> list[dict[str, Any]]:
    return [*(m for d in document["datasets"] for m in d.get("metrics") or []), *(document.get("metrics") or [])]


def relationships(document: dict[str, Any]) -> list[dict[str, Any]]:
    return list(document.get("relationships") or [])


def entities(document: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """Every dataset, field, metric and relationship of ``document``."""
    for ds in document["datasets"]:
        yield ds
        yield from ds.get("fields") or []
        yield from ds.get("metrics") or []
    yield from document.get("metrics") or []
    yield from relationships(document)


def slayer_entries(entity: dict[str, Any]) -> list[dict[str, Any]]:
    return [e for e in entity.get("nonportable_extensions") or [] if e["vendor_name"] == SLAYER]


def payload(entity: dict[str, Any]) -> Any:
    [entry] = slayer_entries(entity)
    return entry["data"]


def carries(entity: dict[str, Any], value: str) -> bool:
    """Whether ``entity``'s SLAYER payload holds the string ``value`` anywhere."""
    def walk(node: Any) -> bool:
        if isinstance(node, dict):
            return any(walk(v) for v in node.values())
        if isinstance(node, list):
            return any(walk(v) for v in node)
        return node == value
    return walk(payload(entity))


def _portable_sql(expression: OSIExpression, *, target: str) -> str | None:
    if not expression.sql:
        return None
    candidate = Candidate(dialect=OSSIE_SQL, text=expression.sql)
    return render(candidate, read(candidate), target=target)


def _own_or_translated(expression: OSIExpression, *, target: str) -> str:
    token = target.upper()
    own = [e.expression for e in expression.nonportable_dialects if e.dialect.strip().upper() == token]
    if own:
        return own[0]
    translation = field_translation(expression.nonportable_dialects, target=token)
    assert translation.text is not None, translation.reason
    return translation.text


def expression_sql(entity: dict[str, Any], *, target: str) -> str:
    """A load's reading of field ``entity``'s expression on ``target`` (a sqlglot dialect): its ``target`` entry
    verbatim, else its ``sql``, else its translated entry."""
    expression = OSIExpression.model_validate(entity["expression"])
    if any(e.dialect.strip().upper() == target.upper() for e in expression.nonportable_dialects):
        return _own_or_translated(expression, target=target)
    return _portable_sql(expression, target=target) or _own_or_translated(expression, target=target)


def metric_sql(entity: dict[str, Any], *, target: str) -> str:
    """Metric ``entity``'s expression on ``target`` (a sqlglot dialect): its ``sql``, else its ``target`` entry
    verbatim, else its translated entry."""
    expression = OSIExpression.model_validate(entity["expression"])
    return _portable_sql(expression, target=target) or _own_or_translated(expression, target=target)


def same_sql(actual: str, expected: str, *, read_dialect: str = "snowflake") -> bool:
    def norm(text: str) -> str:
        return sqlglot.parse_one(text, read=read_dialect).sql(dialect=read_dialect)
    return norm(actual) == norm(expected)


def eval_field(env: Env, ds: dict[str, Any], name: str, *, order_by: str) -> list[Any]:
    """``ds``'s field ``name`` evaluated over its source, ordered by the source field ``order_by``."""
    entity = field(ds, name)
    assert entity is not None, f"no field {name!r} on {ds['name']!r}"
    target = sqlglot_target(env)
    parsed = parse_source(ds["source"])
    source = f"({parsed.query}) AS _src" if parsed.is_query else ds["source"]
    return [r[0] for r in run_sql(env, f"SELECT {expression_sql(entity, target=target)} AS v FROM {source} "
                                       f"ORDER BY {order_by}")]


def sqlglot_target(env: Env) -> str:
    return {"duckdb": "duckdb", "sqlite": "sqlite", "postgres": "postgres"}[env.dialect]


# ─────────────────────────────── report ────────────────────────────────────

def mentions(result: OsiExportResult | ConversionResult, name: str, *, severity: str | None = None,
             category: str | None = None) -> list[ConversionWarning]:
    """Report entries naming ``name`` (as dataset, metric, or in the message), optionally filtered."""
    return [
        e for e in result.entries
        if name in (e.dataset_name, e.metric_name) or name in e.message
        if severity is None or e.severity == severity
        if category is None or e.category == category
    ]


# ───────────────────────────── result comparison ───────────────────────────

def norm_value(value: Any) -> Any:
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (int, float, Decimal)):
        number = float(value)
        return None if math.isnan(number) else round(number, 6)
    if isinstance(value, (date, datetime)):
        return value.isoformat()[:19].replace("T", " ")
    return str(value)


def normalized(data: list[dict[str, Any]]) -> list[tuple[tuple[str, Any], ...]]:
    """Rows as sorted, value-normalized tuples, so equal results compare equal across stores and dialects."""
    return sorted((tuple(sorted((k, norm_value(v)) for k, v in row.items())) for row in data), key=repr)


def doc_text(document: dict[str, Any]) -> str:
    return yaml.safe_dump(document, sort_keys=False)


# ─────────────────────────────── coverage ──────────────────────────────────

_PATH = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*(?:\.\*)?")
_QUOTED = re.compile(r"'[^']*'|\"[^\"]*\"")


class _Shape(BaseModel):
    """An exported document's SLayer view: fields and metrics (with SLayer expressions) and routes per dataset."""

    fields: dict[str, dict[str, str | None]] = {}
    visible: set[tuple[str, str]] = set()
    metrics: dict[tuple[str | None, str], str | None] = {}
    routes: dict[str, dict[str, str]] = {}

    @classmethod
    def of(cls, document: dict[str, Any]) -> _Shape:
        shape = cls()
        for ds in document["datasets"]:
            name = ds["name"]
            own = shape.fields.setdefault(name, {})
            extra = slayer_entries(ds)
            columns = [(c["name"], (payload(c) if slayer_entries(c) else {}).get("field") or {},
                        (c.get("extended_metadata") or {}).get("hidden")) for c in ds.get("fields") or []]
            columns += [(c["name"], c, None) for c in (extra[0]["data"].get("fields") or [] if extra else [])]
            for column, spec, core_hidden in columns:
                own[column] = spec.get("expression")
                if not (core_hidden or spec.get("hidden")):
                    shape.visible.add((name, column))
            for m in ds.get("metrics") or []:
                shape._add_metric(m, default=name)
            for m in extra[0]["data"].get("metrics") or [] if extra else []:
                shape.metrics[(name, m["name"])] = m.get("expression")
        for m in document.get("metrics") or []:
            shape._add_metric(m, default=None)
        for rel in relationships(document):
            declarations = [d for e in slayer_entries(rel) for d in e["data"].get("declarations") or []]
            for d in declarations:
                spec = d["relationship"]
                shape.routes.setdefault(d["dataset"], {})[spec.get("name") or spec["to"]] = spec["to"]
            if not declarations:
                shape.routes.setdefault(rel["from"], {})[rel["name"]] = rel["to"]
        return shape

    def _add_metric(self, entity: dict[str, Any], *, default: str | None) -> None:
        if not slayer_entries(entity):
            self.metrics[(default, entity["name"])] = None
            return
        data = payload(entity)
        self.metrics[(data.get("dataset", default), data["metric"]["name"])] = data["metric"].get("expression")

    def walk(self, anchor: str | None, path: str) -> tuple[str | None, str, list[tuple[str, str]]]:
        """``path`` resolved from ``anchor``: the dataset it ends on, its last name, and the routes it crosses."""
        tokens = path.split(".")
        rowset = tokens[-1] == "*"  # ``a.b.*``: the rows at the end of route a.b, so every name is a hop
        if rowset:
            tokens.pop()
        last = 0 if rowset else 1
        if len(tokens) > last and tokens[0] not in self.routes.get(anchor or "", {}) and tokens[0] in self.fields:
            anchor = tokens.pop(0)
        crossed: list[tuple[str, str]] = []
        while anchor is not None and len(tokens) > last and tokens[0] in self.routes.get(anchor, {}):
            crossed.append((anchor, tokens[0]))
            anchor = self.routes[anchor][tokens.pop(0)]
        return anchor, ".".join(tokens), crossed

    def reads(self, anchor: str | None, expression: str | None, seen: set[tuple[str | None, str]]) -> set[tuple[str, str]]:
        """The routes ``expression`` (anchored at ``anchor``) crosses, through the fields and metrics it reads."""
        crossed: set[tuple[str, str]] = set()
        for path in _PATH.findall(_QUOTED.sub("", expression or "")):
            dataset, name, hops = self.walk(anchor, path)
            crossed |= set(hops)
            if (dataset, name) in seen:
                continue
            seen.add((dataset, name))
            if dataset is not None and name in self.fields.get(dataset, {}):
                crossed |= self.reads(dataset, self.fields[dataset][name], seen)
            elif (dataset, name) in self.metrics:
                crossed |= self.reads(dataset, self.metrics[(dataset, name)], seen)
        return crossed


def _ref(entry: str | dict[str, Any]) -> str:
    return entry if isinstance(entry, str) else entry.get("field") or entry.get("metric") or entry.get("name") or ""


def coverage_gaps(*, document: dict[str, Any], payloads: list[dict[str, Any]]) -> list[str]:
    """Every visible field, metric (grouped and ungrouped) and route of ``document`` that no payload exercised."""
    shape = _Shape.of(document)
    fields: set[tuple[str, str]] = set()
    metrics: set[tuple[tuple[str | None, str], bool]] = set()
    routes: set[tuple[str, str]] = set()
    for p in payloads:
        population = p.get("population")
        dims = [_ref(d) for d in [*(p.get("dimensions") or []), *(p.get("time_dimensions") or [])]]
        for dim in dims:
            dataset, name, hops = shape.walk(population, dim)
            routes |= {*hops, *shape.reads(dataset, name, set())}
            if dataset is not None:
                fields.add((dataset, name))
        for entry in p.get("metrics") or []:
            ref = _ref(entry)
            dataset, name, hops = shape.walk(population, ref) if _PATH.fullmatch(ref) else (None, "", [])
            key = (dataset, name) if (dataset, name) in shape.metrics else (None, ref)
            metrics.add((key, bool(dims)))
            routes |= {*hops, *shape.reads(population, ref, set())}
    gaps = [f"field {d}.{f}" for d, f in sorted(shape.visible - fields)]
    for key in shape.metrics:
        label = ".".join(k for k in key if k)
        gaps += [f"metric {label} {kind}" for grouped, kind in ((False, "ungrouped"), (True, "grouped"))
                 if (key, grouped) not in metrics]
    gaps += [f"relationship {d}.{r}" for d, targets in shape.routes.items() for r in targets if (d, r) not in routes]
    return sorted(gaps)
