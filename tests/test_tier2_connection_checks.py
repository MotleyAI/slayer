"""Connection fields are checked by one rule set at save and at connect (spec: database/execution)."""

from __future__ import annotations

import ast
import warnings
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from slayer.core import errors
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._tier2_connect import FIELDS, NEW_FIELDS, RAW_URLS, make_pki

_REPO = Path(__file__).resolve().parents[1]

_PEM = make_pki(server_hosts=["spark.example"]).ca_pem


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@pytest.fixture(params=["yaml", "sqlite"])
def storage(request: pytest.FixtureRequest, tmp_path: Path) -> StorageBackend:
    if request.param == "yaml":
        return YAMLStorage(base_dir=str(tmp_path))
    return SQLiteStorage(db_path=str(tmp_path / "slayer.db"))


def _ds(ds_type: str, **overrides: Any) -> DatasourceConfig:
    return DatasourceConfig(name=f"{ds_type}_ds", **{**FIELDS[ds_type], **overrides})


def _refusal(ds: DatasourceConfig) -> Any:
    """The typed refusal building ``ds``'s connection raises."""
    with pytest.raises(errors.DatasourceFieldError) as raised:
        ds.get_connection_string()
    return raised.value


def _assert_names(err: Any, *, ds: DatasourceConfig, fields: set[str]) -> None:
    assert err.datasource_name == ds.name
    assert err.ds_type == ds.type
    assert fields <= set(err.fields)
    message = str(err)
    assert ds.name in message
    assert all(f in message for f in fields)


# ---------------------------------------------------------------------------
# One refusal at save and at connect
# ---------------------------------------------------------------------------


async def test_a_missing_required_field_is_refused_at_save(storage: StorageBackend) -> None:
    ds = _ds("databricks", http_path=None)
    with pytest.raises(errors.DatasourceFieldError) as raised:
        await storage.save_datasource(ds)
    _assert_names(raised.value, ds=ds, fields={"http_path"})
    assert "databricks" in str(raised.value)
    assert await storage.get_datasource(ds.name) is None


async def test_the_same_refusal_at_connect(storage: StorageBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    def _refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a connection was attempted")

    monkeypatch.setattr(engine_factory, "_build_engine", _refuse)
    ds = _ds("databricks", http_path=None)
    with pytest.raises(errors.DatasourceFieldError) as at_save:
        await storage.save_datasource(ds)
    with pytest.raises(errors.DatasourceFieldError) as at_connect:
        engine_factory.get_engine(ds)
    assert type(at_connect.value) is type(at_save.value)
    assert set(at_connect.value.fields) == set(at_save.value.fields)
    assert str(at_connect.value) == str(at_save.value)


@pytest.mark.parametrize(
    ("ds_type", "overrides", "fields"),
    [
        ("databricks", {"client_id": "id", "client_secret": "s"}, {"password", "client_id", "client_secret"}),
        ("databricks", {"password": None, "client_id": "id"}, {"client_secret"}),
        ("databricks", {"password": None, "client_secret": "s"}, {"client_id"}),
        ("databricks", {"password": None}, {"password", "client_id", "client_secret"}),
        ("databricks", {"host": None}, {"host"}),
        ("oracle", {"sid": "X"}, {"service_name", "sid"}),
        ("oracle", {"service_name": None}, {"service_name", "sid"}),
        ("oracle", {"password": None}, {"password"}),
        ("athena", {"s3_staging_dir": None}, {"s3_staging_dir", "workgroup"}),
        ("athena", {"region": None}, {"region"}),
        ("presto", {"username": None}, {"username"}),
        ("presto", {"host": None}, {"host"}),
        ("spark", {"host": None}, {"host"}),
        ("spark", {"username": None}, {"username"}),
        ("spark", {"auth_mechanism": "ldap", "username": "u"}, {"password"}),
        ("spark", {"auth_mechanism": "ldap", "username": None, "password": "p"}, {"username"}),
    ],
    ids=[
        "databricks-two-sign-ins", "databricks-half-principal-id", "databricks-half-principal-secret",
        "databricks-no-sign-in", "databricks-no-host", "oracle-service-and-sid", "oracle-neither",
        "oracle-no-password", "athena-no-results-location", "athena-no-region", "presto-no-user", "presto-no-host",
        "spark-no-host", "spark-plain-no-user", "spark-ldap-no-password", "spark-ldap-no-user",
    ],
)
def test_a_missing_or_conflicting_field_is_refused(ds_type: str, overrides: dict[str, Any], fields: set[str]) -> None:
    ds = _ds(ds_type, **overrides)
    _assert_names(_refusal(ds), ds=ds, fields=fields)


@pytest.mark.parametrize(("field", "value"), [("transport", "grpc"), ("auth_mechanism", "kerberos")])
async def test_an_unknown_spark_choice_is_refused(storage: StorageBackend, field: str, value: str) -> None:
    ds = _ds("spark", **{field: value})
    with pytest.raises(errors.DatasourceFieldError) as at_save:
        await storage.save_datasource(ds)
    with pytest.raises(errors.DatasourceFieldError) as at_connect:
        engine_factory.get_engine(ds)
    for raised in (at_save, at_connect):
        _assert_names(raised.value, ds=ds, fields={field})


def test_a_presto_user_is_required_and_no_os_user_is_sent(monkeypatch: pytest.MonkeyPatch) -> None:
    def _refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a request was sent")

    monkeypatch.setattr("requests.Session.request", _refuse)
    ds = _ds("presto", username=None)
    with pytest.raises(errors.DatasourceFieldError) as raised:
        engine_factory.get_engine(ds)
    assert "username" in raised.value.fields


@pytest.mark.parametrize(
    ("ds_type", "overrides", "field"),
    [
        ("oracle", {"http_path": "/x"}, "http_path"),
        ("spark", {"http_path": "cliservice"}, "http_path"),
        ("spark", {"transport": "binary", "http_path": "cliservice"}, "http_path"),
        ("athena", {"host": "athena.example", "s3_staging_dir": "s3://r/"}, "host"),
        ("presto", {"region": "eu-west-1"}, "region"),
        ("databricks", {"service_name": "s"}, "service_name"),
        ("oracle", {"database": "db"}, "database"),
    ],
    ids=["oracle-http_path", "spark-http_path-default", "spark-http_path-binary", "athena-host", "presto-region",
         "databricks-service_name", "oracle-database"],
)
def test_a_field_the_type_does_not_read_is_refused(ds_type: str, overrides: dict[str, Any], field: str) -> None:
    ds = _ds(ds_type, **overrides)
    _assert_names(_refusal(ds), ds=ds, fields={field})


@pytest.mark.parametrize("ds_type", ["presto", "oracle", "spark"])
def test_a_ca_certificate_without_tls_is_refused(ds_type: str) -> None:
    ds = _ds(ds_type, ca_certificate=_PEM)
    _assert_names(_refusal(ds), ds=ds, fields={"tls"})


def test_a_presto_password_without_tls_is_refused() -> None:
    ds = _ds("presto", password="p")
    _assert_names(_refusal(ds), ds=ds, fields={"password", "tls"})


async def test_a_presto_password_without_tls_is_refused_at_save(storage: StorageBackend) -> None:
    ds = _ds("presto", password="p")
    with pytest.raises(errors.DatasourceFieldError) as raised:
        await storage.save_datasource(ds)
    assert {"password", "tls"} <= set(raised.value.fields)


@pytest.mark.parametrize("ds_type", sorted(FIELDS))
async def test_a_complete_datasource_saves(storage: StorageBackend, ds_type: str) -> None:
    ds = _ds(ds_type)
    await storage.save_datasource(ds)
    assert await storage.get_datasource(ds.name) is not None


# ---------------------------------------------------------------------------
# Types shipped before warn and still save
# ---------------------------------------------------------------------------


def _field_warnings(record: list[warnings.WarningMessage]) -> list[str]:
    return [str(w.message) for w in record if any(f in str(w.message) for f in NEW_FIELDS)]


async def test_a_shipped_type_warns_and_still_saves(storage: StorageBackend) -> None:
    ds = DatasourceConfig(name="pg", type="postgres", host="h", http_path="/x")
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        await storage.save_datasource(ds)
    messages = _field_warnings(record)
    assert any("http_path" in m and "postgres" in m for m in messages), messages
    assert await storage.get_datasource("pg") is not None


def test_a_shipped_type_does_not_warn_at_connect() -> None:
    ds = DatasourceConfig(name="pg", type="postgres", host="h", http_path="/x")
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        ds.get_connection_string()
    assert _field_warnings(record) == []


async def test_defaults_raise_no_warning(storage: StorageBackend) -> None:
    ds = DatasourceConfig(name="pg", type="postgres", host="h")
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        await storage.save_datasource(ds)
        loaded = await storage.get_datasource("pg")
        assert loaded is not None
        await storage.save_datasource(loaded)
    assert _field_warnings(record) == []


# ---------------------------------------------------------------------------
# A raw URL skips the field requirements
# ---------------------------------------------------------------------------


_DBX_URL = "databricks://token:t@adb.example?http_path=/sql/1&catalog=c&schema=s"


async def test_a_raw_url_skips_the_field_requirements(storage: StorageBackend) -> None:
    ds = DatasourceConfig(name="dbx", type="databricks", connection_string=_DBX_URL)
    assert ds.get_connection_string() == _DBX_URL
    await storage.save_datasource(ds)


def test_a_raw_url_replaces_the_url_fields() -> None:
    ds = DatasourceConfig(name="dbx", type="databricks", connection_string=_DBX_URL, host="other", catalog="x")
    assert ds.get_connection_string() == _DBX_URL


def _with_ca(ds_type: str, form: str) -> DatasourceConfig:
    """A ``ds_type`` datasource setting ``ca_certificate``, built from fields or from a ``connection_string``."""
    if form == "fields":
        return _ds(ds_type, ca_certificate=_PEM)
    return DatasourceConfig(
        name=f"{ds_type}_ds", type=ds_type, connection_string=RAW_URLS[ds_type], ca_certificate=_PEM,
    )


@pytest.mark.parametrize("form", ["fields", "url"])
@pytest.mark.parametrize("ds_type", ["databricks", "athena"])
async def test_a_ca_certificate_on_a_type_that_reads_none_is_refused(
    storage: StorageBackend, monkeypatch: pytest.MonkeyPatch, ds_type: str, form: str,
) -> None:
    def _refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("an engine was built")

    monkeypatch.setattr(engine_factory, "_build_engine", _refuse)
    ds = _with_ca(ds_type, form)
    with pytest.raises(errors.DatasourceFieldError) as at_save:
        await storage.save_datasource(ds)
    with pytest.raises(errors.DatasourceFieldError) as at_connect:
        engine_factory.get_engine(ds)
    for raised in (at_save, at_connect):
        _assert_names(raised.value, ds=ds, fields={"ca_certificate"})
        assert raised.value.fields == ["ca_certificate"]
        assert _PEM not in str(raised.value)
    assert str(at_connect.value) == str(at_save.value)
    assert await storage.get_datasource(ds.name) is None


@pytest.mark.parametrize("ds_type", ["databricks", "athena"])
def test_both_forms_refuse_a_ca_certificate_alike(ds_type: str) -> None:
    by_fields, by_url = _refusal(_with_ca(ds_type, "fields")), _refusal(_with_ca(ds_type, "url"))
    assert type(by_url) is type(by_fields)
    assert by_url.fields == by_fields.fields


@pytest.mark.parametrize("ds_type", ["oracle", "presto", "spark"])
async def test_a_ca_certificate_still_applies_with_a_connection_string(storage: StorageBackend, ds_type: str) -> None:
    ds = _with_ca(ds_type, "url")
    assert ds.get_connection_string() == RAW_URLS[ds_type]
    await storage.save_datasource(ds)


# ---------------------------------------------------------------------------
# A datasource without a type
# ---------------------------------------------------------------------------


def test_a_datasource_without_a_type_is_refused() -> None:
    ds = DatasourceConfig(name="untyped", host="h")
    err = _refusal(ds)
    assert err.datasource_name == "untyped"
    assert "type" in err.fields
    assert "untyped" in str(err)


async def test_a_datasource_without_a_type_is_refused_at_save(storage: StorageBackend) -> None:
    ds = DatasourceConfig(name="untyped", host="h")
    with pytest.raises(errors.DatasourceFieldError):
        await storage.save_datasource(ds)


# ---------------------------------------------------------------------------
# New fields are unset by default; errors and printed forms carry no secret
# ---------------------------------------------------------------------------


def test_every_new_field_is_unset_by_default() -> None:
    ds = DatasourceConfig(name="d", type="postgres")
    assert {f: getattr(ds, f) for f in NEW_FIELDS} == dict.fromkeys(NEW_FIELDS)


def test_errors_and_printed_forms_carry_no_secret() -> None:
    secrets = {"password": "pw-SECRET-1", "client_secret": "cs-SECRET-2", "ca_certificate": _PEM}
    ds = _ds("databricks", client_id="id", **secrets)
    err = _refusal(ds)
    for value in secrets.values():
        assert value not in str(err)
        assert value not in repr(err)
        assert value not in repr(ds)
        assert value not in str(ds)


# ---------------------------------------------------------------------------
# Law: no datasource-type branch in core.models
# ---------------------------------------------------------------------------


def _type_branches(source: str) -> list[int]:
    """Lines comparing ``self.type`` (or ``<x>.type``) with a literal."""
    lines = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Compare):
            continue
        operands = [node.left, *node.comparators]
        reads_type = any(isinstance(o, ast.Attribute) and o.attr == "type" for o in operands)
        literal = any(
            isinstance(o, ast.Constant) and isinstance(o.value, str)
            or isinstance(o, (ast.Tuple, ast.List, ast.Set)) and any(isinstance(e, ast.Constant) for e in o.elts)
            for o in operands
        )
        if reads_type and literal:
            lines.append(node.lineno)
    return lines


@pytest.mark.parametrize(
    ("source", "found"),
    [("x = self.type in ('a', 'b')", 1), ("x = self.type == 'a'", 1), ("x = self.type is None", 0)],
)
def test_the_type_branch_scan_sees_every_spelling(source: str, found: int) -> None:
    assert len(_type_branches(source)) == found


def test_core_models_branches_on_no_datasource_type() -> None:
    tree = ast.parse((_REPO / "slayer" / "core" / "models.py").read_text())
    (cls,) = [n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "DatasourceConfig"]
    assert _type_branches(ast.unparse(cls)) == []
