"""The MySQL live suite against MariaDB 10.6 and 11.8: every test of ``test_integration_mysql.py`` but ``EXCEPTIONS``,
on a ``mariadb`` datasource (spec: sql/statement-assembly › A MariaDB server returns what a MySQL server returns).

Runs nightly and by hand (``.github/workflows/integration-mariadb.yml``), never per pull request.
"""

from typing import Any

import pytest

from tests.integration import test_integration_mysql as mysql_suite
from tests.integration.test_integration_mysql import Flavour, mariadb

#: MySQL-suite tests not run here, and why.
EXCEPTIONS = {
    name: "already runs on MariaDB per pull request in the MySQL suite (read-only sessions, timeouts, time of day)"
    for name in (
        "test_a_write_through_the_sync_engine_fails", "test_a_write_through_the_async_engine_fails",
        "test_queries_keep_their_timeout_on_a_read_only_session", "TestTimeOfDay",
    )
}
FLAVOURS = {"mariadb-10.6": mariadb("mariadb:10.6"), "mariadb-11.8": mariadb("mariadb:11.8")}

globals().update({
    name: value for name, value in vars(mysql_suite).items() if not name.startswith("__") and name not in EXCEPTIONS
})


@pytest.fixture(scope="session", params=list(FLAVOURS.values()), ids=list(FLAVOURS))
def flavour(request: Any) -> Flavour:
    return request.param
