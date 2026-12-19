"""A ``prestodb/presto`` test container: catalogs mounted, a sized JVM, ready once the memory connector has a worker."""

from __future__ import annotations

import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from pyhive import presto
from testcontainers.core.container import DockerContainer
from testcontainers.core.waiting_utils import wait_for_logs

IMAGE = "prestodb/presto:0.300"
USER = "slayer"
PORT = 8080
_ETC = "/opt/presto-server/etc"
_POLL_SECONDS = 0.05
# The image's own jvm.config at 4 GB: its 1 GB heap dies under the full gate.
_JVM = """-server
-Xmx4G
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+UseGCOverheadLimit
-XX:+ExplicitGCInvokesConcurrent
-XX:+HeapDumpOnOutOfMemoryError
-XX:+ExitOnOutOfMemoryError
-Djdk.attach.allowAttachSelf=true
""" + "".join(f"--add-opens={m}=ALL-UNNAMED\n" for m in (
    "java.base/java.io", "java.base/java.lang", "java.base/java.lang.ref", "java.base/java.lang.reflect",
    "java.base/java.net", "java.base/java.nio", "java.base/java.security", "java.base/javax.security.auth",
    "java.base/javax.security.auth.login", "java.base/java.text", "java.base/java.util",
    "java.base/java.util.concurrent", "java.base/java.util.concurrent.atomic", "java.base/java.util.regex",
    "java.base/jdk.internal.loader", "java.base/sun.security.action", "java.security.jgss/sun.security.krb5",
))
#: A Hive catalog on a file metastore: keeps table and column comments; tables can be dropped.
HIVE_CATALOG = (
    "connector.name=hive-hadoop2\nhive.metastore=file\nhive.metastore.catalog.dir=file:///tmp/hive_catalog\n"
    "hive.allow-drop-table=true\n"
)
MEMORY_CATALOG = "connector.name=memory\n"


def container(*, config_dir: Path, catalogs: Mapping[str, str] = {}) -> DockerContainer:  # noqa: B006 — read only
    """An unstarted container with ``catalogs`` (name → properties) beside the image's own."""
    jvm = config_dir / "jvm.config"
    jvm.write_text(_JVM)
    built = DockerContainer(IMAGE).with_exposed_ports(PORT).with_volume_mapping(str(jvm), f"{_ETC}/jvm.config")
    for name, properties in catalogs.items():
        path = config_dir / f"{name}.properties"
        path.write_text(properties)
        built = built.with_volume_mapping(str(path), f"{_ETC}/catalog/{name}.properties")
    return built


def connect(host: str, port: int, *, catalog: str = "memory", schema: str = "default") -> Any:
    return presto.connect(host=host, port=port, username=USER, catalog=catalog, schema=schema,
                          poll_interval=_POLL_SECONDS, requests_kwargs={"timeout": 60})


def run_once_workers_join(cursor: Any, statement: str, *, deadline: float) -> list[Any]:
    """Run ``statement``; ``SERVER STARTED`` precedes the memory connector seeing a worker, which refuses with
    ``NO_NODES_AVAILABLE`` and no side effect until then."""
    while True:
        try:
            cursor.execute(statement)
            return list(cursor.fetchall())
        except presto.DatabaseError as exc:
            if "NO_NODES_AVAILABLE" not in str(exc) or time.monotonic() > deadline:
                raise
        time.sleep(1)


class NotReady(Exception):
    """The coordinator never started, or no worker ever joined."""


def wait_ready(started: DockerContainer) -> tuple[str, int]:
    """The started container's host and port, once a memory-catalog statement runs."""
    try:
        wait_for_logs(started, "SERVER STARTED", timeout=240)
    except TimeoutError as exc:
        raise NotReady(f"Presto never logged SERVER STARTED: {exc}") from exc
    host, port = started.get_container_host_ip(), int(started.get_exposed_port(PORT))
    conn = connect(host, port)
    try:
        cursor, deadline = conn.cursor(), time.monotonic() + 120
        run_once_workers_join(cursor, "CREATE TABLE memory.default.slayer_ready AS SELECT 1 AS x", deadline=deadline)
        run_once_workers_join(cursor, "DROP TABLE memory.default.slayer_ready", deadline=deadline)
    except presto.DatabaseError as exc:
        if "NO_NODES_AVAILABLE" not in str(exc):
            raise
        raise NotReady(f"no Presto worker joined: {exc}") from exc
    finally:
        conn.close()
    return host, port
