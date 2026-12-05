"""Read sites and read tags in sqlglot ``meta`` are shared, never deep-copied, by a copying transform."""

from __future__ import annotations

import copy

import pytest
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.sql.dialects import get_dialect
from slayer.sql.render.parse import apply_ast_rewrites
from slayer.sql.zoned_reads import READ_TAG, SITE_MARK, ReadSite, ReadTag, ZoneSetting, apply_reads, mark_read

N_COLUMNS = 10


@pytest.fixture
def dataset() -> SlayerDataset:
    return SlayerDataset(
        name="events", sql_table="events", data_source="ds",
        fields=[DatasetField(name=f"c{i}", datatype=DataType.DATETIME) for i in range(N_COLUMNS)],
    )


def _marked_select(dataset: SlayerDataset) -> exp.Select:
    columns = [mark_read(exp.column(f.name, table="events"), ReadSite(dataset=dataset, field=f, column=f.name))
               for f in dataset.fields]
    return exp.select(*columns).from_("events")


def _sites(tree: Expression) -> list[ReadSite]:
    return [c.meta[SITE_MARK] for c in tree.find_all(exp.Column) if SITE_MARK in c.meta]


def _copies(tree: Expression) -> list[Expression]:
    duck = get_dialect("duckdb")
    return [
        copy.deepcopy(tree),
        tree.copy(),
        tree.transform(lambda n: n, copy=True),
        apply_ast_rewrites(tree=tree.copy(), target_dialect=duck, parse_dialect=duck),
    ]


def test_read_site_shared_across_copies(dataset: SlayerDataset) -> None:
    tree = _marked_select(dataset)
    original = _sites(tree)
    for copied in _copies(tree):
        sites = _sites(copied)
        assert len(sites) == N_COLUMNS
        assert all(a is b for a, b in zip(sites, original))
        assert all(s.dataset is dataset for s in sites)


def test_read_tag_shared_across_copies(dataset: SlayerDataset) -> None:
    tree = _marked_select(dataset)
    tag = ReadTag(context="value", outcome="converted")
    first = next(tree.find_all(exp.Column))
    first.meta[READ_TAG] = tag
    for copied in _copies(tree):
        assert next(copied.find_all(exp.Column)).meta[READ_TAG] is tag


def test_dataset_never_deep_copied(dataset: SlayerDataset, monkeypatch: pytest.MonkeyPatch) -> None:
    tree = _marked_select(dataset)
    calls = []
    original = SlayerDataset.__deepcopy__

    def counting(self, memo=None):
        calls.append(self.name)
        return original(self, memo)

    monkeypatch.setattr(SlayerDataset, "__deepcopy__", counting)
    _copies(tree)
    assert calls == []


def test_apply_reads_same_on_a_copy(dataset: SlayerDataset) -> None:
    duck = get_dialect("duckdb")
    setting = ZoneSetting()
    tree = _marked_select(dataset)
    copied = tree.copy()
    assert (apply_reads(copied, dialect=duck, setting=setting).sql("duckdb")
            == apply_reads(tree, dialect=duck, setting=setting).sql("duckdb"))
    assert _sites(copied) == []
    assert _sites(tree) == []
