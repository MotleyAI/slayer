"""Fixtures for the Flight SQL tests: the Apache ``flight-sql-jdbc-driver`` JAR (downloaded once into
``tests/.cache/``; skips without Java), a JDBC URL formatter and a JayDeBeAPI connection factory."""

import shutil
import urllib.request
from collections.abc import Callable
from pathlib import Path

import pytest

JDBC_DRIVER_VERSION = "18.3.0"
JDBC_DRIVER_URL = (
    "https://repo1.maven.org/maven2/org/apache/arrow/flight-sql-jdbc-driver/"
    f"{JDBC_DRIVER_VERSION}/flight-sql-jdbc-driver-{JDBC_DRIVER_VERSION}.jar"
)
JDBC_DRIVER_CLASS = "org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver"
CACHE_DIR = Path(__file__).resolve().parent.parent / ".cache"


def _java_on_path() -> bool:
    return shutil.which("java") is not None


@pytest.fixture(scope="session")
def jdbc_jar() -> Path:
    """Download (once) and return the path to the Apache flight-sql-jdbc-driver JAR."""
    if not _java_on_path():
        pytest.skip("Java >= 11 required on PATH for Flight SQL JDBC tests")

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    jar_path = CACHE_DIR / f"flight-sql-jdbc-driver-{JDBC_DRIVER_VERSION}.jar"

    if not jar_path.exists():
        try:
            urllib.request.urlretrieve(JDBC_DRIVER_URL, jar_path)
        except Exception as exc:
            pytest.skip(f"Could not download flight-sql-jdbc-driver: {exc}")

    if jar_path.stat().st_size < 1_000_000:
        # Partial download — drop the stub so the next run re-fetches.
        jar_path.unlink(missing_ok=True)
        pytest.skip("Cached flight-sql-jdbc-driver JAR looks corrupted")

    return jar_path


def _format_flight_jdbc_url(
    *,
    host: str,
    port: int,
    use_encryption: bool = False,
    token: str | None = None,
) -> str:
    params = [f"useEncryption={'true' if use_encryption else 'false'}"]
    if token is not None:
        params.append(f"token={token}")
    return f"jdbc:arrow-flight-sql://{host}:{port}/?{'&'.join(params)}"


@pytest.fixture
def flight_jdbc_url() -> Callable[..., str]:
    return _format_flight_jdbc_url


_ARROW_JVM_OPENS = (
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
)


def _ensure_jvm_started_for_arrow(jar_path: Path) -> None:
    """Pre-start JPype's JVM with the ``--add-opens`` flags Arrow needs on Java 17+."""
    import jpype

    if jpype.isJVMStarted():
        return
    jpype.startJVM(
        jpype.getDefaultJVMPath(),
        *_ARROW_JVM_OPENS,
        classpath=[str(jar_path)],
        convertStrings=True,
    )


@pytest.fixture
def jaydebeapi_connect(jdbc_jar: Path) -> Callable[..., object]:
    """Return a factory that opens a JayDeBeAPI connection to a Flight SQL URL."""
    import jaydebeapi

    _ensure_jvm_started_for_arrow(jdbc_jar)

    def _connect(url: str, driver_args: list[str] | None = None):
        return jaydebeapi.connect(
            JDBC_DRIVER_CLASS,
            url,
            driver_args if driver_args is not None else [],
            str(jdbc_jar),
        )

    return _connect
