"""Writes a frozen scott store of query-backed datasets and query memories, under ``before/`` or ``with_text/``.

``before`` saves each query as JSON and is run by the release before statement texts are stored; ``with_text``
saves each as a SLayer SQL statement and is run by the release that introduces them. Run from the repository root:
``poetry run python -m tests.fixtures.stored_statements.build before|with_text``. The committed output is what later
releases must load; never regenerate it to make a test pass.
"""

from __future__ import annotations

import asyncio
import shutil
import sys
import tempfile
from pathlib import Path

from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from tests._mcp_flavours import call, flavoured_server
from tests._slayer_sql_fixtures import converted
from tests._slayer_sql_surfaces import SCOTT_DS, open_store, scott_store, store_dir

HERE = Path(__file__).parent
#: The datasource's own granularity, read by the custom-bucket statement.
HALF = {"name": "half", "base": "month", "multiple": 6}
#: Dataset name -> statement.
DATASETS = {
    "payroll": "-- payroll by job\nSELECT  emp.job, SUM(emp.sal) AS total\nFROM emp\nGROUP BY 1",
    "job_top": ("WITH per_job AS (SELECT emp.job AS job, SUM(emp.sal) AS total FROM emp GROUP BY 1),\n"
                "     tops AS (SELECT MAX(per_job.total) AS top FROM per_job)\nSELECT tops.top FROM tops"),
    "jobs_union": "SELECT emp.job FROM emp WHERE emp.deptno = 10\nUNION\nSELECT emp.job FROM emp WHERE emp.deptno = 20",
    "monthly": "SELECT date_trunc('month', emp.hiredate) AS m, SUM(emp.sal) AS total FROM emp GROUP BY 1",
    "halves": "SELECT date_trunc('half', emp.hiredate) AS h, SUM(emp.sal) AS total FROM emp GROUP BY 1",
    "late_hires": "SELECT emp.job, SUM(emp.sal) AS total FROM emp WHERE emp.hiredate > DATE '1981-06-01' GROUP BY 1",
    "bare": "SELECT job, SUM(sal) AS total FROM emp GROUP BY 1",
    "top_sal": "WITH EXTEND emp (METRIC top_sal AS max(sal))\nSELECT emp.job, AGG(emp.top_sal) AS t FROM emp GROUP BY 1",
}
#: Memory id -> statement (one query each).
MEMORIES = {f"kb.{name}": DATASETS[name] for name in ("payroll", "monthly", "halves", "late_hires", "bare", "top_sal")}
#: The ``before`` store: one of each, saved as JSON.
BEFORE = ("payroll", "job_top")


def _ok(reply: str) -> None:
    if reply.startswith("Error"):
        raise SystemExit(reply)


async def _write(base: Path, *, with_text: bool) -> None:
    storage = await scott_store(base)
    config = await storage.get_datasource(SCOTT_DS)
    assert config is not None
    await storage.save_datasource(DatasourceConfig.model_validate({**config.model_dump(), "granularities": [HALF]}))
    names = list(DATASETS) if with_text else list(BEFORE)
    engine = SlayerQueryEngine(storage=open_store(base))
    try:
        queries = {name: await converted(engine, DATASETS[name]) for name in names if name != "jobs_union"}
    finally:
        await engine.aclose()
    server = flavoured_server(open_store(base), flavor="sql")
    try:
        for name in names:
            _ok(await call(server, "create_dataset", name=name, query=DATASETS[name] if with_text else queries[name]))
        for memory_id, text in MEMORIES.items():
            name = memory_id.removeprefix("kb.")
            if name in names:
                linked = text if with_text else queries[name][0]
                _ok(await call(server, "save_memory", learning=f"Example: {name}", linked_entities=linked,
                               id=memory_id))
    finally:
        await getattr(server, "_slayer_engine").aclose()
    await storage.save_datasource(DatasourceConfig.model_validate(
        {**config.model_dump(), "granularities": [HALF], "database": "scott.duckdb"}))


def main(mode: str, out: Path) -> None:
    if mode not in ("before", "with_text"):
        raise SystemExit(f"mode must be before or with_text, not {mode!r}")
    with tempfile.TemporaryDirectory() as scratch:
        base = Path(scratch)
        asyncio.run(_write(base, with_text=mode == "with_text"))
        target = out / mode
        shutil.rmtree(target, ignore_errors=True)
        shutil.copytree(store_dir(base), target, ignore=shutil.ignore_patterns("embeddings.db", "*.lock"))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "", Path(sys.argv[2]) if len(sys.argv) > 2 else HERE)
