"""``storage_base_dir``: the directory auxiliary files sit in, for every storage path and URI form."""

from __future__ import annotations

import pytest

from slayer.storage.base import storage_base_dir


@pytest.mark.parametrize(("path", "want"), [
    ("/data/slayer", "/data/slayer"),
    ("/data/slayer.db", "/data"),
    ("/data/slayer.sqlite", "/data"),
    ("/data/slayer.sqlite3", "/data"),
    ("slayer.db", "."),
    ("yaml:///data/slayer", "/data/slayer"),
    ("sqlite:///data/slayer.db", "/data"),
    ("sqlite://rel/slayer.db", "rel"),
    ("SQLITE:///data/slayer.db", "/data"),
    ("s3://bucket/slayer", "."),
], ids=["yaml_dir", "db", "sqlite", "sqlite3", "bare_db", "yaml_uri", "sqlite_uri", "relative_sqlite_uri",
        "upper_case_scheme", "another_scheme"])
def test_the_directory_of_a_storage(path: str, want: str) -> None:
    assert storage_base_dir(path) == want
