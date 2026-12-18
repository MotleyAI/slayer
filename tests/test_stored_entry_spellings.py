"""A SLAYER entry's pre-2.0 spelling warns in a document being saved, and converts silently in a stored one."""

from __future__ import annotations

import warnings
from pathlib import Path

import yaml

from slayer.core.deprecation import DeprecatedInputFutureWarning
from slayer.core.semantic_model import OSSIE_VERSION
from tests._stored_format_fixtures import DS, make_storage, store_with_datasource

DOCUMENT = "shop"
TEXT = yaml.safe_dump({
    "version": OSSIE_VERSION,
    "name": DOCUMENT,
    "datasets": [{
        "name": "orders",
        "source": "orders",
        "fields": [{"name": "status", "expression": {"sql": "status"}, "datatype": "String"}],
        "nonportable_extensions": [{"vendor_name": "SLAYER", "data": {
            "version": 4, "entity": "orders", "fingerprint": "0", "kind": "dataset",
            "fields": [{"name": "completed", "sql": "status = 'completed'"}],
        }}],
    }],
}, sort_keys=False)


def sql_deprecations(caught: list[warnings.WarningMessage]) -> list[str]:
    return [str(w.message) for w in caught
            if issubclass(w.category, DeprecatedInputFutureWarning) and str(w.message).startswith("sql is deprecated")]


async def test_a_saved_documents_entry_spelling_warns_and_its_stored_form_loads_quietly(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    with warnings.catch_warnings(record=True) as saving:
        warnings.simplefilter("always")
        await storage.save_semantic_model_text(data_source=DS, name=DOCUMENT, text=TEXT)
    assert sql_deprecations(saving)
    with warnings.catch_warnings(record=True) as loading:
        warnings.simplefilter("always")
        loaded = await make_storage("yaml", tmp_path).get_dataset("orders", data_source=DS)
    assert loaded is not None
    assert sql_deprecations(loading) == []
