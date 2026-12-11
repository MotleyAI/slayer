"""Session fixture for the live-Superset e2e suite: Superset 6.1.0 + psycopg2 in Docker (host network) against an
in-process, token-protected pg-serve on the jaffle demo with "today" frozen at the corpus capture date."""

from __future__ import annotations

import contextlib
import datetime
import secrets
import shutil
import socket
import subprocess
import threading
import time
import types
import uuid
from collections.abc import Generator, Iterator
from pathlib import Path
from typing import Any

import pytest
import requests
from pydantic import BaseModel, ConfigDict

from slayer.core.time_points import SLAYER_NOW
from slayer.demo import jaffle_shop
from slayer.demo.jaffle_shop import resolve_demo_db_path
from slayer.pg_facade.connection import PgConnection
from slayer.storage.base import StorageBackend
from tests.integration._live_env import skip_unavailable
from tests.integration._pg_serve_helpers import DEMO_DATASOURCE, start_pg_demo_server

SUPERSET_IMAGE = "slayer-superset-e2e:6.1.0"
DOCKERFILE_DIR = Path(__file__).resolve().parents[1] / "corpora" / "superset"
#: The corpus capture date; the demo's dates and the engine's clock are frozen at it.
FROZEN_TODAY = datetime.date(2026, 12, 10)
FROZEN_NOW = "2026-12-10T12:00:00"
ADMIN_USER = "admin"
ADMIN_PASSWORD = "slayer-superset-e2e-pw"  # NOSONAR(S2068) — fixture credential
PG_USER = "tester"
TOKEN = secrets.token_urlsafe(32)
CONTAINER_LOG_DUMP_PATH = "/tmp/slayer-superset-e2e-container.log"  # NOSONAR(S5443) — fixed path for CI to read

DOCKER_INFO_TIMEOUT_S = 60  # a daemon busy loading a cached image answers slowly
DOCKER_BUILD_TIMEOUT_S = 1800
DOCKER_EXEC_TIMEOUT_S = 600
HEALTH_TIMEOUT_S = 300
REQUEST_TIMEOUT_S = 180


class SupersetClient:
    """Superset's REST API as the admin: bearer token, CSRF token and referer."""

    def __init__(self, *, base_url: str) -> None:
        self.base_url = base_url
        self._session = requests.Session()
        login = self.call("POST", "/api/v1/security/login", json={
            "username": ADMIN_USER, "password": ADMIN_PASSWORD, "provider": "db", "refresh": True})
        self._session.headers["Authorization"] = f"Bearer {login.json()['access_token']}"
        self._session.headers["X-CSRFToken"] = self.call("GET", "/api/v1/security/csrf_token/").json()["result"]
        self._session.headers["Referer"] = base_url

    def call(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        return self._session.request(method, self.base_url + path, timeout=REQUEST_TIMEOUT_S, **kwargs)

    def ok(self, method: str, path: str, **kwargs: Any) -> Any:
        """The JSON body of a 2xx response; anything else fails with the body."""
        response = self.call(method, path, **kwargs)
        assert response.ok, f"{method} {path}: {response.status_code} {response.text[:2000]}"
        return response.json()


class StatementLog:
    """Every simple-query text pg-serve received, in order."""

    def __init__(self) -> None:
        self.texts: list[str] = []
        self._lock = threading.Lock()

    def add(self, sql: str) -> None:
        with self._lock:
            self.texts.append(sql)


class SupersetE2EEnv(BaseModel):
    """The running Superset and the pg-serve behind it."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    client: SupersetClient
    sqlalchemy_uri: str
    pg_port: int
    pg_password: str
    storage: StorageBackend
    #: A copy of the demo database, for statements whose oracle is the database itself.
    oracle_db: str
    statements: StatementLog


def _docker_available() -> bool:
    if shutil.which("docker") is None:
        return False
    try:
        done = subprocess.run(["docker", "info", "--format", "{{.ServerVersion}}"], capture_output=True, text=True,
                              timeout=DOCKER_INFO_TIMEOUT_S)
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return False
    return done.returncode == 0 and bool(done.stdout.strip())


def _docker(*args: str, timeout: float) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)


def _ensure_image() -> None:
    if _docker("image", "inspect", SUPERSET_IMAGE, timeout=30).returncode == 0:
        return
    built = _docker("build", "-t", SUPERSET_IMAGE, str(DOCKERFILE_DIR), timeout=DOCKER_BUILD_TIMEOUT_S)
    if built.returncode != 0:
        skip_unavailable(f"building {SUPERSET_IMAGE} failed: {built.stderr.strip()[-2000:]}")


def _free_port() -> int:
    with contextlib.closing(socket.socket()) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _start_superset(*, port: int) -> str:
    """Run the container on the host network, then migrate, add the admin and init; returns its id."""
    name = f"slayer-superset-e2e-{uuid.uuid4().hex[:8]}"
    ran = _docker("run", "-d", "--rm", "--name", name, "--network", "host",
                  "-e", f"SUPERSET_SECRET_KEY={secrets.token_urlsafe(32)}",
                  "-e", "SUPERSET_BIND_ADDRESS=127.0.0.1", "-e", f"SUPERSET_PORT={port}",
                  SUPERSET_IMAGE, timeout=DOCKER_EXEC_TIMEOUT_S)
    if ran.returncode != 0:
        raise RuntimeError(f"docker run failed: {ran.stderr.strip()}")
    container = ran.stdout.strip()
    try:
        for command in (["superset", "db", "upgrade"],
                        ["superset", "fab", "create-admin", "--username", ADMIN_USER, "--firstname", "SLayer",
                         "--lastname", "Tester", "--email", "admin@slayer.test", "--password", ADMIN_PASSWORD],
                        ["superset", "init"]):
            done = _docker("exec", container, *command, timeout=DOCKER_EXEC_TIMEOUT_S)
            if done.returncode != 0:
                raise RuntimeError(f"{' '.join(command)} failed: {done.stderr.strip()[-2000:]}")
    except Exception:
        _stop(container)
        raise
    return container


def _stop(container: str | None) -> None:
    if not container:
        return
    with contextlib.suppress(Exception):
        Path(CONTAINER_LOG_DUMP_PATH).write_text(_docker("logs", "--tail", "400", container, timeout=10).stdout)
    with contextlib.suppress(Exception):
        _docker("stop", container, timeout=30)


def _wait_for_health(base_url: str) -> bool:
    deadline = time.monotonic() + HEALTH_TIMEOUT_S
    while time.monotonic() < deadline:
        with contextlib.suppress(requests.RequestException):
            if requests.get(f"{base_url}/health", timeout=5).status_code == 200:
                return True
        time.sleep(2)
    return False


class _FrozenDate(datetime.date):
    @classmethod
    def today(cls) -> datetime.date:
        return FROZEN_TODAY


@contextlib.contextmanager
def frozen_demo_clock() -> Generator[None]:
    """The demo build shifts its dates to end on ``FROZEN_TODAY``; engines built inside read ``FROZEN_NOW``."""
    frozen = types.ModuleType("datetime")
    frozen.__dict__.update(vars(datetime))
    frozen.date = _FrozenDate  # pyright: ignore[reportAttributeAccessIssue]
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(jaffle_shop, "dt", frozen)
        patch.setenv(SLAYER_NOW, FROZEN_NOW)
        yield


@contextlib.contextmanager
def recorded_statements(log: StatementLog) -> Generator[None]:
    """Record every simple-query text pg-serve receives in ``log``."""
    original = PgConnection._handle_simple_query  # pyright: ignore[reportPrivateUsage]

    async def recording(self: PgConnection, sql: str) -> None:
        log.add(sql)
        await original(self, sql)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(PgConnection, "_handle_simple_query", recording)
        yield


@pytest.fixture(scope="session")
def superset_e2e_env(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SupersetE2EEnv]:
    """Session-scoped Superset + pg-serve bootstrap."""
    if not _docker_available():
        skip_unavailable("Docker is unavailable; the superset_e2e suite needs a working Docker daemon")
    _ensure_image()
    statements = StatementLog()
    sink: list[StorageBackend] = []
    base = tmp_path_factory.mktemp("superset-pg")
    container = loop = thread = None
    with recorded_statements(statements):
        try:
            with frozen_demo_clock():
                loop, thread, _, pg_port = start_pg_demo_server(token=TOKEN, storage_sink=sink, base_dir=str(base))
            oracle_db = str(base / "oracle.duckdb")
            shutil.copy2(resolve_demo_db_path(str(base)), oracle_db)
            superset_port = _free_port()
            container = _start_superset(port=superset_port)
            base_url = f"http://127.0.0.1:{superset_port}"
            if not _wait_for_health(base_url):
                skip_unavailable(f"Superset never became healthy within {HEALTH_TIMEOUT_S}s")
            client = SupersetClient(base_url=base_url)
            uri = f"postgresql+psycopg2://{PG_USER}:{TOKEN}@127.0.0.1:{pg_port}/{DEMO_DATASOURCE}"
            yield SupersetE2EEnv(client=client, sqlalchemy_uri=uri, pg_port=pg_port, pg_password=TOKEN,
                                 storage=sink[0], oracle_db=oracle_db, statements=statements)
        finally:
            _stop(container)
            if loop is not None and thread is not None:
                with contextlib.suppress(Exception):
                    loop.call_soon_threadsafe(loop.stop)
                thread.join(timeout=5)


__all__ = ["StatementLog", "SupersetClient", "SupersetE2EEnv", "superset_e2e_env"]
