"""An ``apache/spark`` Thrift-server test container, on Spark 3.5 and the newest Spark 4."""

from __future__ import annotations

import os
from collections.abc import Iterable
from typing import Any

try:
    from impala import dbapi as impala_dbapi
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.waiting_utils import wait_for_logs
except ImportError as _missing:  # reported by the suites, so a required environment fails the run
    IMPORT_ERROR: ImportError | None = _missing
else:
    IMPORT_ERROR = None

IMAGES = ("apache/spark:3.5.10", "apache/spark:4.3.0")
#: One image of ``IMAGES`` to run alone (a CI matrix job); unset runs both.
IMAGE_ENV = "SLAYER_SPARK_IMAGE"
PORT = 10000

Server = tuple[str, int]


def images() -> tuple[str, ...]:
    chosen = os.environ.get(IMAGE_ENV)
    if not chosen:
        return IMAGES
    assert chosen in IMAGES, f"{IMAGE_ENV}={chosen!r} is not one of {IMAGES}"
    return (chosen,)


def version(image: str) -> str:
    return image.rpartition(":")[2]


def thrift_server(image: str, *options: str, conf: Iterable[str] = ()) -> DockerContainer:
    """An unstarted Thrift server with ``options`` as ``--hiveconf`` and ``conf`` as ``--conf``."""
    flags = " ".join([*(f"--hiveconf {c}" for c in options), *(f"--conf {c}" for c in conf)])
    return (
        DockerContainer(image)
        .with_exposed_ports(PORT)
        .with_command(["/bin/bash", "-c", f"SPARK_NO_DAEMONIZE=true /opt/spark/sbin/start-thriftserver.sh {flags}"])
    )


def started(container: DockerContainer) -> Server:
    wait_for_logs(container, "HiveThriftServer2 started", timeout=240)
    return container.get_container_host_ip(), int(container.get_exposed_port(PORT))


def run(server: Server, statements: Iterable[str], *, database: str | None = None) -> list[tuple[Any, ...]]:
    """Run ``statements`` in order on a raw driver cursor; the last one's rows."""
    host, port = server
    rows: list[tuple[Any, ...]] = []
    conn = impala_dbapi.connect(host=host, port=port, auth_mechanism="PLAIN", user="seed", password="x",
                                database=database)
    try:
        cursor = conn.cursor()
        for statement in statements:
            cursor.execute(statement)
            reads = statement.lstrip().upper().startswith(("SELECT", "SHOW"))  # a DDL's result set cannot be fetched
            rows = [tuple(row) for row in cursor.fetchall()] if reads else []
    finally:
        conn.close()
    return rows
