"""Serve the jaffle demo over the Postgres wire, logging every received statement and every error sent as JSONL."""

import argparse
import json
import threading
import time
from pathlib import Path
from typing import Any

from slayer.pg_facade import protocol as proto
from slayer.pg_facade.connection import PgConnection
from tests.integration._pg_serve_helpers import start_pg_demo_server


def _install_capture(out_path: Path) -> None:
    """Wrap ``PgConnection``'s simple-query, Parse and error handlers to append one JSONL line per event."""
    lock = threading.Lock()
    simple_query = PgConnection._handle_simple_query
    parse = PgConnection._handle_parse
    send_error = PgConnection._send_error

    def log(kind: str, sql: str, extra: dict[str, Any] | None = None) -> None:
        with lock, out_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"t": time.time(), "kind": kind, "sql": sql, **(extra or {})}) + "\n")

    async def logged_simple_query(self: PgConnection, sql: str) -> None:
        log("simple", sql)
        await simple_query(self, sql)

    async def logged_parse(self: PgConnection, msg: proto.ParseMessage) -> None:
        log("parse", msg.query, {"name": msg.name, "oids": list(msg.parameter_oids)})
        await parse(self, msg)

    async def logged_send_error(self: PgConnection, *, code: str, message: str, severity: str = "ERROR") -> None:
        log("error", "", {"code": code, "message": message})
        await send_error(self, code=code, message=message, severity=severity)

    PgConnection._handle_simple_query = logged_simple_query
    PgConnection._handle_parse = logged_parse
    PgConnection._send_error = logged_send_error


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="JSONL file the captured statements and errors are appended to")
    parser.add_argument("base_dir", help="directory the jaffle demo is built in")
    parser.add_argument("port_file", type=Path, help="file the served port is written to")
    args = parser.parse_args()
    _install_capture(args.out)
    _, thread, _, port = start_pg_demo_server(token="capture-token", bind_host="0.0.0.0", base_dir=args.base_dir)
    args.port_file.write_text(str(port))
    print("serving on", port, flush=True)
    thread.join()


if __name__ == "__main__":
    main()
