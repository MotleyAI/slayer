"""A `${NAME}` reference counts as set at save; its form is checked at connect (spec: database/execution)."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, ConfigDict

from slayer.core import errors
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.sql.dialects import _BY_DS_TYPE
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._tier2_connect import FIELDS, RAW_URLS

_REDSHIFT_URL = "redshift+redshift_connector://u:p@wg.example:5439/dev"


class FormCheck(BaseModel):
    """One save-time check of a value's form: a field holding ``variable``'s reference, a value it refuses, one it takes."""

    model_config = ConfigDict(frozen=True)

    id: str
    ds_type: str
    field: str
    variable: str
    malformed: str
    well_formed: str
    base: dict[str, Any]


def _url_check(ds_type: str, case: str, malformed: str, *, well_formed: str) -> FormCheck:
    return FormCheck(id=f"{ds_type}-url-{case}", ds_type=ds_type, field="connection_string", variable="DB_URL",
                     malformed=malformed, well_formed=well_formed, base={"type": ds_type})


def _field_check(ds_type: str, field: str, variable: str, *, malformed: str, well_formed: str) -> FormCheck:
    base = {**FIELDS[ds_type]}
    base.pop(field, None)
    return FormCheck(id=f"{ds_type}-{field}", ds_type=ds_type, field=field, variable=variable, malformed=malformed,
                     well_formed=well_formed, base=base)


_MD_URL = RAW_URLS["motherduck"]
_MD_BARE = _MD_URL.partition("?")[0]

FORM_CHECKS: tuple[FormCheck, ...] = (
    # presto: URL parses; no password without https; https keeps verify on
    _url_check("presto", "unparseable", "not a url", well_formed=RAW_URLS["presto"]),
    _url_check("presto", "password-over-http", "presto://u:pw@presto.example:8080/hive",
               well_formed=RAW_URLS["presto"]),
    _url_check("presto", "verify-off", "presto://u@presto.example:8443/hive?protocol=https&verify=false",
               well_formed=RAW_URLS["presto"]),
    # oracle: URL parses; ssl_server_dn_match stays on
    _url_check("oracle", "unparseable", "not a url", well_formed=RAW_URLS["oracle"]),
    _url_check("oracle", "dn-match-off", RAW_URLS["oracle"] + "&ssl_server_dn_match=false",
               well_formed=RAW_URLS["oracle"]),
    # redshift: URL parses; a supported driver; TLS not weakened
    _url_check("redshift", "unparseable", "not a url", well_formed=_REDSHIFT_URL),
    _url_check("redshift", "unsupported-driver", "redshift+psycopg2cffi://u@h.example:5439/d",
               well_formed=_REDSHIFT_URL),
    _url_check("redshift", "sslmode-disable", _REDSHIFT_URL + "?sslmode=disable", well_formed=_REDSHIFT_URL),
    # athena: URL parses; its own keys; no foreign identity
    _url_check("athena", "unparseable", "not a url", well_formed=RAW_URLS["athena"]),
    _url_check("athena", "no-keys", "awsathena+rest://athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F",
               well_formed=RAW_URLS["athena"]),
    _url_check("athena", "profile", RAW_URLS["athena"] + "&profile_name=p", well_formed=RAW_URLS["athena"]),
    # motherduck: URL parses; psycopg only; sslmode=verify-full
    _url_check("motherduck", "unparseable", "not a url", well_formed=_MD_URL),
    _url_check("motherduck", "unsupported-driver", _MD_URL.replace("+psycopg://", "+psycopg2://"), well_formed=_MD_URL),
    _url_check("motherduck", "no-verify-full", _MD_BARE + "?sslmode=require", well_formed=_MD_URL),
    # spark: URL parses; impala://; TLS switches are switches and verify; use_http_transport is a switch
    _url_check("spark", "unparseable", "not a url", well_formed=RAW_URLS["spark"]),
    _url_check("spark", "not-impala", "hive://u@spark.example:10000/default", well_formed=RAW_URLS["spark"]),
    _url_check("spark", "tls-switch", RAW_URLS["spark"] + "?use_ssl=maybe", well_formed=RAW_URLS["spark"]),
    _url_check("spark", "unverified-tls", RAW_URLS["spark"] + "?use_ssl=true", well_formed=RAW_URLS["spark"]),
    _url_check("spark", "http-switch", RAW_URLS["spark"] + "?use_http_transport=maybe",
               well_formed=RAW_URLS["spark"]),
    # choices and patterns on fields
    _field_check("spark", "transport", "SPARK_TRANSPORT", malformed="carrier-pigeon", well_formed="binary"),
    _field_check("spark", "auth_mechanism", "SPARK_AUTH", malformed="kerberos", well_formed="plain"),
    _field_check("motherduck", "region", "MD_REGION", malformed="US_East", well_formed="eu-central-1"),
)

#: One check per referenced field, for the save of the reference.
_REFERENCED = tuple({(c.ds_type, c.field): c for c in FORM_CHECKS}.values())


class _Reached(Exception):
    """Raised by the engine-build spy once a connection's datasource passed every check."""


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@pytest.fixture(autouse=True)
def _unset_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in {c.variable for c in FORM_CHECKS} | {"HTTP_PATH", "UNSET_HTTP_PATH", "PW", "UNSET_DB_URL",
                                                     "UNSET_MD_REGION"}:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture(params=["yaml", "sqlite"])
def storage(request: pytest.FixtureRequest, tmp_path: Path) -> StorageBackend:
    if request.param == "yaml":
        return YAMLStorage(base_dir=str(tmp_path))
    return SQLiteStorage(db_path=str(tmp_path / "slayer.db"))


@pytest.fixture
def no_engine(monkeypatch: pytest.MonkeyPatch) -> None:
    def _refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("an engine was built")

    monkeypatch.setattr(engine_factory, "_build_engine", _refuse)
    monkeypatch.setattr(sa, "create_engine", _refuse)


def _via_engine_factory(ds: DatasourceConfig) -> str:
    return engine_factory.get_engine(ds).url.render_as_string(hide_password=False)


def _via_client(ds: DatasourceConfig) -> str:
    client = SlayerSQLClient(datasource=ds)
    try:
        return client.connection_url().render_as_string(hide_password=False)
    finally:
        client.close()


CONNECT_POINTS: dict[str, Callable[[DatasourceConfig], str]] = {
    "engine_factory": _via_engine_factory, "client": _via_client,
}


def _ds(check: FormCheck, value: str) -> DatasourceConfig:
    return DatasourceConfig(name=f"{check.ds_type}_ds", **{**check.base, check.field: value})


def _reference(check: FormCheck) -> str:
    return "${" + check.variable + "}"


async def _stored(storage: StorageBackend, name: str) -> dict[str, Any]:
    raw = await storage._stored_raw(kind="datasource", data_source=None, name=name)
    assert raw is not None, f"{name} was not stored"
    return raw


async def _save_error(ds: DatasourceConfig, *, tmp_path: Path) -> Exception:
    """What a save of ``ds`` raises."""
    store = YAMLStorage(base_dir=str(tmp_path / "expected"))
    with pytest.raises(Exception) as raised:
        await store.save_datasource(ds)
    return raised.value


def _assert_same_error(got: Exception, *, expected: Exception) -> None:
    assert type(got) is type(expected)
    assert str(got) == str(expected)
    if isinstance(expected, errors.DatasourceFieldError):
        assert isinstance(got, errors.DatasourceFieldError)
        assert got.fields == expected.fields
        assert got.datasource_name == expected.datasource_name


# ---------------------------------------------------------------------------
# Each check of a value's form: the reference saves, the literal is refused, the resolved value is refused at connect
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("check", _REFERENCED, ids=[f"{c.ds_type}-{c.field}" for c in _REFERENCED])
async def test_a_reference_skips_the_form_check_at_save(storage: StorageBackend, check: FormCheck) -> None:
    ds = _ds(check, _reference(check))
    await storage.save_datasource(ds)
    assert (await _stored(storage, ds.name))[check.field] == _reference(check)


@pytest.mark.parametrize("check", FORM_CHECKS, ids=[c.id for c in FORM_CHECKS])
async def test_a_malformed_literal_is_still_refused_at_save(storage: StorageBackend, check: FormCheck) -> None:
    ds = _ds(check, check.malformed)
    with pytest.raises(Exception) as checked:
        ds.check_connection()
    with pytest.raises(Exception) as at_save:
        await storage.save_datasource(ds)
    _assert_same_error(at_save.value, expected=checked.value)
    assert await storage._stored_raw(kind="datasource", data_source=None, name=ds.name) is None


@pytest.mark.parametrize("connect", sorted(CONNECT_POINTS))
@pytest.mark.parametrize("check", FORM_CHECKS, ids=[c.id for c in FORM_CHECKS])
async def test_a_malformed_resolved_value_is_refused_at_connect(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, no_engine: None, check: FormCheck, connect: str,
) -> None:
    expected = await _save_error(_ds(check, check.malformed), tmp_path=tmp_path)
    monkeypatch.setenv(check.variable, check.malformed)
    ds, connect_to = _ds(check, _reference(check)), CONNECT_POINTS[connect]
    with pytest.raises(type(expected)) as raised:
        connect_to(ds)
    _assert_same_error(raised.value, expected=expected)


@pytest.mark.parametrize("check", FORM_CHECKS, ids=[c.id for c in FORM_CHECKS])
def test_a_well_formed_resolved_value_passes_the_check_at_connect(
    monkeypatch: pytest.MonkeyPatch, check: FormCheck,
) -> None:
    expected_url = _ds(check, check.well_formed).get_connection_string()
    monkeypatch.setenv(check.variable, check.well_formed)
    built: list[dict[str, Any]] = []

    def _spy(**kwargs: Any) -> Any:
        built.append(kwargs)
        raise _Reached

    monkeypatch.setattr(engine_factory, "_build_engine", _spy)
    ds = _ds(check, _reference(check))
    with pytest.raises(_Reached):
        engine_factory.get_engine(ds)
    (call,) = built
    assert call["connection_string"] == expected_url
    assert getattr(call["datasource"], check.field) == check.well_formed


@pytest.mark.parametrize("check", FORM_CHECKS, ids=[c.id for c in FORM_CHECKS])
def test_a_client_connects_through_the_resolved_value(monkeypatch: pytest.MonkeyPatch, check: FormCheck) -> None:
    expected_url = _ds(check, check.well_formed).get_connection_string()
    monkeypatch.setenv(check.variable, check.well_formed)
    assert _via_client(_ds(check, _reference(check))) == expected_url


async def test_a_referenced_url_saved_then_malformed_is_refused_at_connect(
    storage: StorageBackend, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, no_engine: None,
) -> None:
    """The spec's presto scenario end to end: saved with the variable unset, connected with it malformed."""
    expected = await _save_error(DatasourceConfig(name="presto_ds", type="presto", connection_string="not a url"),
                                 tmp_path=tmp_path)
    ds = DatasourceConfig(name="presto_ds", type="presto", connection_string="${DB_URL}")
    await storage.save_datasource(ds)
    monkeypatch.setenv("DB_URL", "not a url")
    for connect in CONNECT_POINTS.values():
        with pytest.raises(type(expected)) as raised:
            connect(ds)
        _assert_same_error(raised.value, expected=expected)


# ---------------------------------------------------------------------------
# A rule reading a field's value applies to its resolved value at connect
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("connect", sorted(CONNECT_POINTS))
@pytest.mark.parametrize(
    ("field", "variable", "value", "extra", "fields"),
    [
        ("auth_mechanism", "SPARK_AUTH", "ldap", {}, ["password"]),
        ("transport", "SPARK_TRANSPORT", "binary", {"http_path": "cliservice"}, ["http_path"]),
    ],
    ids=["ldap-needs-password", "http_path-needs-http"],
)
async def test_a_value_dependent_rule_applies_to_the_resolved_value_at_connect(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, no_engine: None, field: str, variable: str, value: str,
    extra: dict[str, Any], fields: list[str], connect: str,
) -> None:
    base = {**FIELDS["spark"], **extra}
    expected = await _save_error(DatasourceConfig(name="spark_ds", **{**base, field: value}), tmp_path=tmp_path)
    assert isinstance(expected, errors.DatasourceFieldError)
    assert expected.fields == fields
    monkeypatch.setenv(variable, value)
    ds = DatasourceConfig(name="spark_ds", **{**base, field: "${" + variable + "}"})
    with pytest.raises(errors.DatasourceFieldError) as raised:
        CONNECT_POINTS[connect](ds)
    _assert_same_error(raised.value, expected=expected)


# ---------------------------------------------------------------------------
# A referenced connection string saves on every type
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("ds_type", sorted(_BY_DS_TYPE))
async def test_a_referenced_connection_string_saves_on_every_type(storage: StorageBackend, ds_type: str) -> None:
    ds = DatasourceConfig(name=f"{ds_type}_ds", type=ds_type, connection_string="${DB_URL}")
    await storage.save_datasource(ds)
    assert (await _stored(storage, ds.name))["connection_string"] == "${DB_URL}"


# ---------------------------------------------------------------------------
# A reference counts as set
# ---------------------------------------------------------------------------


async def test_a_reference_counts_as_set(storage: StorageBackend) -> None:
    ds = DatasourceConfig(name="databricks_ds", **{**FIELDS["databricks"], "http_path": "${HTTP_PATH}"})
    await storage.save_datasource(ds)
    assert (await _stored(storage, ds.name))["http_path"] == "${HTTP_PATH}"


async def test_a_referenced_presto_password_still_needs_tls(storage: StorageBackend) -> None:
    ds = DatasourceConfig(name="presto_ds", **{**FIELDS["presto"], "password": "${PW}"})
    with pytest.raises(errors.DatasourceFieldError) as raised:
        await storage.save_datasource(ds)
    assert {"password", "tls"} <= set(raised.value.fields)


# ---------------------------------------------------------------------------
# An unset variable is reported before the field rules
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("connect", sorted(CONNECT_POINTS))
async def test_an_unset_variable_is_reported_before_the_field_rules(
    storage: StorageBackend, no_engine: None, connect: str,
) -> None:
    ds = DatasourceConfig(name="databricks_ds", **{**FIELDS["databricks"], "http_path": "${UNSET_HTTP_PATH}"})
    await storage.save_datasource(ds)
    with pytest.raises(errors.UnresolvedEnvironmentVariableError) as raised:
        CONNECT_POINTS[connect](ds)
    assert not isinstance(raised.value, errors.DatasourceFieldError)
    assert raised.value.datasource_name == "databricks_ds"
    assert raised.value.variables == ["UNSET_HTTP_PATH"]
    assert "databricks_ds" in str(raised.value)
    assert "UNSET_HTTP_PATH" in str(raised.value)


@pytest.mark.parametrize("connect", sorted(CONNECT_POINTS))
@pytest.mark.parametrize(
    ("overrides", "variable"),
    [
        ({**FIELDS["motherduck"], "region": "${UNSET_MD_REGION}"}, "UNSET_MD_REGION"),
        ({"type": "presto", "connection_string": "${UNSET_DB_URL}"}, "UNSET_DB_URL"),
    ],
    ids=["motherduck-region", "presto-connection_string"],
)
def test_an_unset_variable_comes_before_a_form_check(
    no_engine: None, overrides: dict[str, Any], variable: str, connect: str,
) -> None:
    ds = DatasourceConfig(name="ds", **overrides)
    with pytest.raises(errors.UnresolvedEnvironmentVariableError) as raised:
        CONNECT_POINTS[connect](ds)
    assert raised.value.datasource_name == "ds"
    assert raised.value.variables == [variable]
