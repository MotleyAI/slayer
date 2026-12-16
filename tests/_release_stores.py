"""Whole-store helpers: every committed release corpus, store snapshots, unchanged re-saves and upstream validation.

A snapshot is every YAML file's bytes and every SQLite row of a store, SLayer's own files included; lock files,
dot-files (journals, staging) and the ``.locks`` folder are transient and left out.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import warnings
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import BaseModel, ConfigDict

import slayer.core.warnings as slayer_warnings
from slayer.core.errors import OssieDocumentInvalidError, ReservedFunctionNameError
from scripts import ossie_schema_drift as drift_check
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import open_connection
from tests._dev2243_fixtures import CORPUS as OSSIE_CORPUS
from tests._upgrade_corpus import Corpus, release_param

YAML_STORE = "yaml_store"
SQLITE_STORE = "sqlite_store.db"


class Release(BaseModel):
    """A committed release corpus and what ``slayer storage upgrade`` reports on it."""

    model_config = ConfigDict(frozen=True)
    name: str
    data_files: tuple[str, ...] = ("data.duckdb",)
    #: ``(kind, data_source.name)`` of each document the upgrade reports and leaves as it is.
    refused: tuple[tuple[str, str], ...] = ()
    #: Ontology and mapping documents the release stored.
    ontologies: bool = False
    #: ``(data_source, dataset)`` whose unchanged client save a current save check refuses, writing nothing.
    refused_saves: tuple[tuple[str, str], ...] = ()

    @property
    def exit_code(self) -> int:
        return 1 if self.refused else 0

    def corpus(self) -> Corpus:
        return Corpus.load(release=self.name, datasources=(), data_files=self.data_files)


#: Defines both ``metric`` and ``metric_aggregation``, so ``metric`` stays unrenamed and a save refuses it.
_TAKEN = (("agg_taken", "orders"),)
RELEASES = [
    Release(name="v0_10_2", data_files=("data.duckdb", "data.sqlite")),
    Release(name="v1_8_2"),
    Release(name="v1_10_0"),
    Release(name="v2_0_0", refused_saves=_TAKEN),
    Release(name="v2_1_0", refused=(("semantic model", "casts.casting"),), ontologies=True, refused_saves=_TAKEN),
    Release(name="v2_2_0", ontologies=True, refused_saves=_TAKEN),
    Release(name="v2_3_0", ontologies=True, refused_saves=_TAKEN),
]
RELEASE_PARAMS = [release_param(r.name, r) for r in RELEASES]


# --------------------------------------------------------------------------- #
# Snapshots
# --------------------------------------------------------------------------- #
def _transient(path: Path, *, root: Path) -> bool:
    parts = path.relative_to(root).parts
    return path.suffix == ".lock" or any(p.startswith(".") for p in parts)


def sqlite_rows(path: Path) -> dict[str, list[str]]:
    """Every table of the SQLite file ``path`` → its rows, each as JSON, sorted."""
    with open_connection(path) as con:
        tables = [r[0] for r in con.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        return {t: sorted(json.dumps(list(r), default=repr) for r in con.execute(f'SELECT * FROM "{t}"'))  # NOSONAR(S2077) — test
                for t in tables}


def snapshot(tmp: Path, *, backend: str) -> dict[str, Any]:
    """The store under ``tmp``: each YAML store file's bytes (a SQLite sidecar by its rows), or every SQLite row."""
    if backend == "sqlite":
        return {f"{SQLITE_STORE}:{t}": rows for t, rows in sqlite_rows(tmp / SQLITE_STORE).items()}
    root = tmp / YAML_STORE
    out: dict[str, Any] = {}
    for path in sorted(root.rglob("*")):
        if path.is_file() and not _transient(path, root=root):
            out[str(path.relative_to(root))] = sqlite_rows(path) if path.suffix == ".db" else path.read_bytes()
    return out


def changed(before: dict[str, Any], after: dict[str, Any]) -> list[str]:
    """The snapshot entries that differ, were added or were removed."""
    return sorted(k for k in before.keys() | after.keys() if before.get(k) != after.get(k))


# --------------------------------------------------------------------------- #
# Upgrade report and warnings
# --------------------------------------------------------------------------- #
def reported(out: str) -> list[str]:
    """The report lines of an upgrade's stdout naming a document it did not bring to the current form."""
    heads = [line for line in out.splitlines() if line and not line[0].isspace()]
    return [line for line in heads if not line.endswith((": upgraded", ": current"))]


def reported_documents(out: str) -> list[tuple[str, str]]:
    """``(kind, identity)`` of each document ``reported`` names."""
    out_pairs = []
    for line in reported(out):
        head = line.split(":", 1)[0]
        kind, _, identity = head.rpartition(" ")
        out_pairs.append((kind, identity))
    return out_pairs


def upgrade_warnings(record: list[warnings.WarningMessage]) -> list[Any]:
    carrier = slayer_warnings.SlayerStoredUpgradeNeededWarning
    return [getattr(w.message, "payload") for w in record if isinstance(w.message, carrier)]


# --------------------------------------------------------------------------- #
# Loads and unchanged re-saves
# --------------------------------------------------------------------------- #
class Unloadable(BaseModel):
    """A document a load reports as failing, by its load kind and identity."""

    model_config = ConfigDict(frozen=True)
    kind: str
    data_source: str | None
    name: str


async def load_everything(storage: StorageBackend) -> list[Unloadable]:
    """Load every datasource, dataset, model, memory, ontology and mapping; the documents that fail to load."""
    failures: list[Unloadable] = []
    for ds in await storage.list_datasources():
        assert await storage.get_datasource(ds) is not None
        _, errs = await storage.load_datasets(data_source=ds)
        failures += [Unloadable(kind=e.kind, data_source=ds, name=e.name) for e in errs]
        known = {e.name for e in errs if e.kind == "semantic_model"}
        for _, name in await storage.list_semantic_models(ds):
            if name in known:
                continue
            try:
                assert await storage.semantic_model_document(name, ds) is not None, (ds, name)
            except OssieDocumentInvalidError:
                failures.append(Unloadable(kind="semantic_model", data_source=ds, name=name))
    await storage.list_memories()
    if storage._supports_ontologies():
        _, errs = await storage.load_ontologies()
        failures += [Unloadable(kind=e.kind, data_source=None, name=e.name) for e in errs]
        _, errs = await storage.load_ontology_mappings()
        failures += [Unloadable(kind=e.kind, data_source=e.data_source, name=e.name) for e in errs]
    return failures


async def resave_everything(storage: StorageBackend, *, refused: tuple[tuple[str, str], ...] = ()) -> int:
    """Save every loadable dataset, model, ontology and mapping unchanged through its client save; how many saved. Each
    ``refused`` ``(data_source, dataset)`` save must raise ``ReservedFunctionNameError``."""
    count = 0
    for ds in await storage.list_datasources():
        loaded, errs = await storage.load_datasets(data_source=ds)
        for dataset in loaded:
            if (ds, dataset.name) in refused:
                with pytest.raises(ReservedFunctionNameError):
                    await storage.save_dataset(dataset)
                continue
            await storage.save_dataset(dataset)
            count += 1
        unloadable = {e.name for e in errs if e.kind == "semantic_model"}
        for _, name in await storage.list_semantic_models(ds):
            text = await storage.get_semantic_model_text(name, data_source=ds)
            if name not in unloadable and text is not None:
                await storage.save_semantic_model_text(data_source=ds, name=name, text=text)
                count += 1
    if storage._supports_ontologies():
        for name in await storage.list_ontologies():
            text = await storage.get_ontology_text(name)
            assert text is not None
            await storage.save_ontology_text(name=name, text=text)
            count += 1
        for ds, name in await storage.list_ontology_mappings():
            text = await storage.get_ontology_mapping_text(name, ds)
            assert text is not None
            await storage.save_ontology_mapping_text(data_source=ds, name=name, text=text)
            count += 1
    return count


# --------------------------------------------------------------------------- #
# Upstream's validator
# --------------------------------------------------------------------------- #
#: Runs upstream ``validate_document`` on each item of a JSON list of {id, kind, document, base}; prints
#: {id: [non-warning diagnostic, ...]}. ``kind`` picks the schema: model, ontology or mapping.
_DRIVER = """\
import importlib.util, json, sys
from pathlib import Path
spec = importlib.util.spec_from_file_location("validate", sys.argv[1])
validate = importlib.util.module_from_spec(spec)
sys.modules["validate"] = validate
spec.loader.exec_module(validate)
root = Path(sys.argv[1]).parent.parent
schemas = {"model": json.loads((root / "core-spec" / "ossie-schema.json").read_text(encoding="utf-8")),
           **{k: json.loads((root / "ontology" / f"{k}.json").read_text(encoding="utf-8")) for k in ("ontology", "mapping")}}
out = {}
for item in json.loads(open(sys.argv[2], encoding="utf-8").read()):
    base = Path(item["base"]) if item.get("base") else None
    try:
        found = validate.validate_document(item["document"], schemas[item["kind"]], base)
    except Exception as exc:
        found = [f"raised {type(exc).__name__}: {exc}"]
    out[item["id"]] = [str(f) for f in found if not isinstance(f, validate.ValidationWarning)]
print(json.dumps(out))
"""


class Checked(BaseModel):
    """One document handed to upstream's validator."""

    id: str
    kind: str
    document: Any
    base: str | None = None


def upstream_errors(items: list[Checked], *, tmp: Path) -> dict[str, list[str]]:
    """Upstream's errors per item id, from one ``uv run``; skips without uv."""
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv is not on PATH; upstream's validator runs through `uv run`")
    copy = tmp / "ossie_validator"
    if not copy.exists():
        for part in ("validation", "core-spec", "python", "ontology"):
            shutil.copytree(OSSIE_CORPUS / part, copy / part)
    payload = copy / "items.json"
    payload.write_text(json.dumps([i.model_dump() for i in items]), encoding="utf-8")
    driver = copy / "driver.py"
    driver.write_text(_DRIVER, encoding="utf-8")
    validate = copy / "validation" / "validate.py"
    deps = drift_check.script_dependencies(validate)
    run = subprocess.run([uv, "run", "--no-project", *(a for d in deps for a in ("--with", d)), "python", str(driver),
                          str(validate), str(payload)], capture_output=True, text=True, check=False, timeout=900,
                         cwd=copy / "validation")
    assert run.returncode == 0, run.stderr[-4000:]
    return json.loads(run.stdout.strip().splitlines()[-1])


def _ref(document: dict[str, Any], key: str) -> dict[str, Any]:
    ref = document.get(key)
    assert isinstance(ref, dict), (key, ref)
    assert ref.get("name"), (key, ref)
    assert ref.get("iri"), (key, ref)
    return ref


async def stored_documents(storage: StorageBackend, *, tmp: Path,
                           skip: frozenset[tuple[str, str]] = frozenset()) -> list[Checked]:
    """Every stored model resolved (its datasets inlined), ontology and mapping; ``skip`` holds unloadable
    ``(data_source, model)`` pairs. A mapping's base holds what its references name, at their ``iri``."""
    items: list[Checked] = []
    models: dict[str, dict[str, Any]] = {}
    for ds in await storage.list_datasources():
        for _, name in await storage.list_semantic_models(ds):
            if (ds, name) in skip:
                continue
            found = await storage.semantic_model_document(name, ds)
            assert found is not None, (ds, name)
            models[name] = found[1]
            items.append(Checked(id=f"model {ds}.{name}", kind="model", document=found[1]))
    ontologies: dict[str, str] = {}
    if storage._supports_ontologies():
        for name in await storage.list_ontologies():
            text = await storage.get_ontology_text(name)
            assert text is not None
            ontologies[name] = text
            items.append(Checked(id=f"ontology {name}", kind="ontology", document=yaml.safe_load(text)))
        for n, (ds, name) in enumerate(await storage.list_ontology_mappings()):
            text = await storage.get_ontology_mapping_text(name, ds)
            assert text is not None
            document = yaml.safe_load(text)
            base = tmp / "mappings" / str(n)
            ontology, model = _ref(document, "ontology_ref"), _ref(document, "semantic_model_ref")
            for iri, content in ((ontology["iri"], ontologies[ontology["name"]]),
                                 (model["iri"], yaml.safe_dump(models[model["name"]], sort_keys=False,
                                                               allow_unicode=True))):
                (base / iri).parent.mkdir(parents=True, exist_ok=True)
                (base / iri).write_text(content, encoding="utf-8")
            items.append(Checked(id=f"mapping {ds}.{name}", kind="mapping", document=document, base=str(base)))
    return items
