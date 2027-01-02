"""``regexp_extract`` returns the numbered group on Postgres (spec: compatibility/sqlglot-releases › The unit suite
renders the same statements)."""

from __future__ import annotations

from typing import Any

import pytest

from tests._dev2120_fixtures import LIB, Case, library_cases, lib_dataset, run_case, server_table_statements
from tests._pg_helpers import pg_database, pg_query_engine

pytest.importorskip("pytest_postgresql")

from pytest_postgresql import factories  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

postgresql_proc = factories.postgresql_proc(port=None)

EXTRACT_CASES = [c for c in library_cases() if c.case_id.startswith("regexp_extract|")]


@pytest.mark.parametrize("case", EXTRACT_CASES, ids=lambda c: c.case_id)
async def test_regexp_extract_returns_its_group_on_postgres(postgresql_proc: Any, tmp_path, case: Case) -> None:
    with pg_database(postgresql_proc, statements=server_table_statements(LIB, dialect="postgres"), name="pg") as ds:
        async with pg_query_engine(ds, base_dir=str(tmp_path / "store"), datasets=[lib_dataset(data_source="pg")],
                                   validate=False) as engine:
            await run_case(engine, case)
