"""A stored-format save or load does the same work whatever the size of its datasource: it reads, parses, decomposes,
validates and renders only the dataset it touches; counted, never timed."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.models import SlayerDataset
from slayer.storage.base import StorageBackend
from slayer.storage.ossie_render import RenderedDatasets
from tests._per_file_fixtures import FIELDS, Work, counting, linked_store
from tests._stored_format_fixtures import DS, STORAGES, link, table_dataset

SIZES = (1, 80)


async def _saved(storage: StorageBackend, name: str, description: str) -> None:
    current = await storage.get_dataset(name, data_source=DS)
    assert current is not None
    await storage.save_dataset(current.model_copy(update={"description": description}))


def _new(n: int, *, base: Path, related: bool = True) -> SlayerDataset:
    """Dataset ``t<n>`` described by ``base``, relating to ``t<n-1>`` when ``related``."""
    return table_dataset(f"t{n}", fields=FIELDS, primary_key=["id"], description=str(base),
                         relationships=[link(f"t{n - 1}", from_columns=["parent_id"], to_columns=["id"])]
                         if related else [])


def _existing(n: int) -> set[str]:
    """The datasets and relationships of a store of ``n``."""
    return {f"t{i}" for i in range(n)} | {f"t{i}_parent" for i in range(1, n)}


async def _save_cost(kind: str, base: Path, monkeypatch: pytest.MonkeyPatch, *, n: int) -> Work:
    """The work of saving the last dataset of a store of ``n``, its relationships unchanged."""
    storage = await linked_store(kind, base, n=n)
    last = f"t{n - 1}"
    await _saved(storage, last, f"written by SLayer {base}")
    await storage.get_dataset(last, data_source=DS)
    work = counting(monkeypatch, kind=kind, base=base)
    current = await storage.get_dataset(last, data_source=DS)
    assert current is not None
    work.reset()
    await storage.save_dataset(current.model_copy(update={"description": f"saved {base}"}))
    done = work.model_copy(deep=True)
    found = await storage.get_dataset(last, data_source=DS)
    assert found is not None
    assert found.description == f"saved {base}"
    return done


@pytest.mark.parametrize("kind", STORAGES)
async def test_saving_an_existing_dataset_costs_the_same_at_any_size(kind: str, tmp_path: Path,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    costs = []
    for n in SIZES:
        with monkeypatch.context() as m:
            work = await _save_cost(kind, tmp_path / str(n), m, n=n)
        last = f"t{n - 1}"
        assert set(work.pieces) <= {last, f"{last}_parent"}, work.pieces
        assert set(work.renders) <= {f"t{n - 2}"}, work.renders  # its relationship's target at most
        assert set(work.copies) <= {last}, work.copies
        assert len(work.pieces) <= 2, work.pieces  # each permitted one once, whatever the size
        assert len(work.renders) <= 1, work.renders
        assert len(work.copies) <= 2, work.copies
        costs.append({k: v for k, v in work.counts().items() if k not in ("pieces", "renders", "copies")})
        assert len(work.writes) == 1, work.writes
        assert work.writes[0].endswith(".dataset.yaml"), work.writes
        assert len(work.reads) <= 1, work
        assert len(work.parses) <= 1, work
        assert len(work.builds) <= 1, work
    assert costs[0] == costs[1]


async def _add_cost(kind: str, base: Path, monkeypatch: pytest.MonkeyPatch, *, n: int, related: bool) -> Work:
    """The work of adding ``t<n>`` to a store of ``n``, then reading it back."""
    storage = await linked_store(kind, base, n=n)
    await storage.get_dataset("t0", data_source=DS)
    work = counting(monkeypatch, kind=kind, base=base)
    await storage.get_dataset("t0", data_source=DS)
    work.reset()
    await storage.save_dataset(_new(n, base=base, related=related))
    assert await storage.get_dataset(f"t{n}", data_source=DS) is not None
    return work


@pytest.mark.parametrize("kind", STORAGES)
async def test_adding_a_dataset_costs_the_same_at_any_size(kind: str, tmp_path: Path,
                                                           monkeypatch: pytest.MonkeyPatch) -> None:
    costs = []
    for n in SIZES:
        with monkeypatch.context() as m:
            work = await _add_cost(kind, tmp_path / str(n), m, n=n, related=True)
        assert not set(work.pieces) & _existing(n), work.pieces
        assert sorted(w.endswith(".semantic_model.yaml") for w in work.writes) == [False, True], work.writes
        assert not [t for t in work.parses if "dataset_refs" in t], "the model document written is parsed again"
        assert set(work.builds) <= {f"t{n}"}, work.builds
        costs.append({k: v for k, v in work.counts().items() if k not in ("pieces", "renders", "copies")})
    assert costs[0] == costs[1]


@pytest.mark.parametrize("kind", STORAGES)
async def test_adding_an_unrelated_dataset_decomposes_no_existing_one(kind: str, tmp_path: Path,
                                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    work = await _add_cost(kind, tmp_path, monkeypatch, n=SIZES[-1], related=False)
    assert set(work.builds) <= {f"t{SIZES[-1]}"}, work.builds
    assert not set(work.pieces) & _existing(SIZES[-1]), work.pieces


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("n", SIZES)
async def test_reading_an_unchanged_folder_reads_and_parses_no_file(kind: str, n: int, tmp_path: Path,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await linked_store(kind, tmp_path, n=n)
    await storage.get_dataset("t0", data_source=DS)
    work = counting(monkeypatch, kind=kind, base=tmp_path)
    found = await storage.get_dataset("t0", data_source=DS)
    assert found is not None
    assert (work.reads, work.parses, work.builds) == ([], [], [])


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_save_deep_copies_no_peer(kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = await _save_cost(kind, tmp_path, monkeypatch, n=SIZES[-1])
    assert set(work.copies) <= {f"t{SIZES[-1] - 1}"}, sorted(set(work.copies))


@pytest.mark.parametrize("kind", STORAGES)
async def test_admission_renders_only_the_peers_it_reads(kind: str, tmp_path: Path,
                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await linked_store(kind, tmp_path, n=SIZES[-1])
    await _saved(storage, "t0", f"written by SLayer {tmp_path}")
    work = counting(monkeypatch, kind=kind, base=tmp_path)
    await _saved(storage, "t0", f"saved {tmp_path}")  # t0 relates to nothing and reads no other dataset
    assert work.renders == [], sorted(set(work.renders))


def test_a_deferred_peer_whose_render_fails_fails_every_lookup() -> None:
    rendered = RenderedDatasets()

    def render(name: str) -> None:
        raise RuntimeError(f"cannot render {name}")

    rendered.defer(["orders"], render=render)
    for look in (lambda: rendered["orders"], lambda: rendered.get("orders"), lambda: "orders" in rendered):
        with pytest.raises(RuntimeError, match="cannot render orders"):
            look()
