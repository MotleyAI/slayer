"""Probe: serve the jaffle demo over the Postgres wire, logging every received statement as JSONL."""

import json
import sys
import threading
import time

from slayer.pg_facade import connection as conn_mod
from tests.integration._pg_serve_helpers import start_pg_demo_server

out_path, base_dir, port_file = sys.argv[1], sys.argv[2], sys.argv[3]
lock = threading.Lock()


def _log(kind: str, sql: str, extra: dict | None = None) -> None:
    with lock, open(out_path, "a") as f:
        f.write(json.dumps({"t": time.time(), "kind": kind, "sql": sql, **(extra or {})}) + "\n")


orig_simple = conn_mod.PgConnection._handle_simple_query
orig_parse = conn_mod.PgConnection._handle_parse
orig_send_error = getattr(conn_mod.PgConnection, "_send_error", None)


async def simple(self, sql):
    _log("simple", sql)
    if sql.strip().lower() == "select pg_catalog.version()":  # probe workaround for bug 1
        sql = "select version()"
    return await orig_simple(self, sql)


async def parse(self, msg):
    _log("parse", msg.query, {"name": msg.name, "oids": list(msg.parameter_oids)})
    return await orig_parse(self, msg)


async def send_error(self, *, code, message, severity="ERROR"):
    _log("error", "", {"code": code, "message": message})
    return await orig_send_error(self, code=code, message=message, severity=severity)


from slayer.core.enums import DataType  # noqa: E402
from slayer.facade import catalog_sql  # noqa: E402
from slayer.facade.rows import FacadeColumn  # noqa: E402

catalog_sql._PG_CATALOG_NAMES = catalog_sql._PG_CATALOG_NAMES | {"pg_sequence"}  # probe workaround for bug 3
_orig_build = catalog_sql.build_catalog_relations


def _build(*a, **kw):
    rels = _orig_build(*a, **kw)
    seq_cols = ["seqrelid", "seqstart", "seqincrement", "seqmin", "seqmax", "seqcache", "seqcycle"]
    rels.append(catalog_sql.CatalogRelation(
        name="pg_sequence", rows=[], columns=[FacadeColumn(name=c, type=DataType.INTEGER) for c in seq_cols]))
    for r in rels:
        if r.name == "pg_constraint":
            r.columns.append(FacadeColumn(name="conindid", type=DataType.INTEGER))
        if r.name == "pg_type":
            r.columns.append(FacadeColumn(name="typdefault", type=DataType.STRING))
    return rels


catalog_sql.build_catalog_relations = _build
_exec_cls = [v for v in vars(catalog_sql).values() if isinstance(v, type) and hasattr(v, "_register_stubs")][0]
_orig_stubs = _exec_cls._register_stubs


def _stubs(self):
    _orig_stubs(self)
    args = ", ".join(f"a{i}" for i in range(14))
    self._conn.execute(f"CREATE MACRO json_build_object({args}) AS NULL")  # probe workaround for bug 2
    for tbl, col in (("pg_index", "indkey"), ("pg_constraint", "conkey"), ("pg_constraint", "confkey")):
        self._conn.execute(f'ALTER TABLE "{tbl}" ALTER COLUMN "{col}" SET DATA TYPE SMALLINT[]')  # bug 5
    for tbl, col, typ in (("pg_index", "indexprs", "VARCHAR"), ("pg_index", "indpred", "VARCHAR"),
                          ("pg_index", "indoption", "SMALLINT[]"), ("pg_index", "indnullsnotdistinct", "BOOLEAN"),
                          ("pg_class", "reloptions", "VARCHAR[]")):
        self._conn.execute(f'ALTER TABLE "{tbl}" ADD COLUMN "{col}" {typ}')  # bug 6
    self._conn.execute("DROP MACRO _slayer_format_type")  # bug 4
    self._conn.execute(
        "CREATE MACRO _slayer_format_type(p_oid, p_typmod) AS CASE COALESCE((SELECT typname FROM pg_type WHERE oid = p_oid LIMIT 1), 'text') "
        "WHEN 'int8' THEN 'bigint' WHEN 'float8' THEN 'double precision' WHEN 'bool' THEN 'boolean' "
        "WHEN 'timestamp' THEN 'timestamp without time zone' WHEN 'time' THEN 'time without time zone' "
        "ELSE COALESCE((SELECT typname FROM pg_type WHERE oid = p_oid LIMIT 1), 'text') END")


_exec_cls._register_stubs = _stubs
conn_mod.build_catalog_relations = _build
conn_mod.PgConnection._send_error = send_error
conn_mod.PgConnection._handle_simple_query = simple
conn_mod.PgConnection._handle_parse = parse

loop, thread, host, port = start_pg_demo_server(token="capture-token", bind_host="0.0.0.0", base_dir=base_dir)
with open(port_file, "w") as f:
    f.write(str(port))
print("serving on", port, flush=True)
thread.join()
