"""TLS verifies the server, the CA file lives with its engine, and a changed setting builds a new engine
(spec: database/execution)."""

from __future__ import annotations

import gc
import ssl
import stat
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from slayer.core import errors
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from tests._tier2_connect import FIELDS, connect_kwargs, datasource_kwargs, files_holding, make_pki

_PEM = make_pki(server_hosts=["spark.example"]).ca_pem
_OTHER_PEM = make_pki(server_hosts=["spark.example"], ca_name="Another CA").ca_pem


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    held = bool(engine_factory._engine_cache)
    engine_factory.reset_cache()
    if held:  # nothing cached → no engine (or CA file) left to collect
        gc.collect()


@pytest.fixture
def temp_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The process's temporary directory, isolated for this test."""
    root = tmp_path / "tmp"
    root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(root))
    return root


def _ds(ds_type: str, name: str | None = None, **overrides: Any) -> DatasourceConfig:
    return DatasourceConfig(name=name or f"{ds_type}_ds", **{**FIELDS[ds_type], **overrides})


def _assert_private_file(path: str | Path, pem: str) -> None:
    file = Path(path)
    assert pem in file.read_text()
    assert stat.S_IMODE(file.stat().st_mode) == 0o600


# ---------------------------------------------------------------------------
# Each driver is told to verify the certificate and the host name
# ---------------------------------------------------------------------------


def test_presto_over_tls_verifies_against_the_trust_store() -> None:
    kwargs = datasource_kwargs(_ds("presto", tls=True, port=8443))
    assert kwargs["protocol"] == "https"
    assert kwargs.get("requests_kwargs", {}).get("verify", True) is True


def test_presto_over_tls_verifies_against_its_ca(temp_root: Path) -> None:
    kwargs = datasource_kwargs(_ds("presto", tls=True, port=8443, ca_certificate=_PEM))
    assert kwargs["protocol"] == "https"
    _assert_private_file(kwargs["requests_kwargs"]["verify"], _PEM)


def test_a_presto_password_over_tls_connects() -> None:
    kwargs = datasource_kwargs(_ds("presto", tls=True, port=8443, password="pw"))
    assert kwargs["protocol"] == "https"
    assert kwargs["username"] == "u"
    auth = kwargs.get("requests_kwargs", {}).get("auth")
    assert kwargs.get("password") == "pw" or (auth is not None and auth.password == "pw")


def _oracle_over_tcps(kwargs: dict[str, Any]) -> bool:
    return "tcps" in str(kwargs.get("dsn", "")).lower() or kwargs.get("protocol") == "tcps"


def _oracle_trusts(kwargs: dict[str, Any], pem: str) -> bool:
    """Whether oracledb is given ``pem`` as its trust anchor: an SSL context or a wallet directory holding it."""
    context = kwargs.get("ssl_context")
    if isinstance(context, ssl.SSLContext):
        certs: list[Any] = context.get_ca_certs()
        names = [dict(rdn[0] for rdn in cert["subject"]).get("commonName") for cert in certs]
        return context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname and "SLayer test CA" in names
    wallet = kwargs.get("wallet_location")
    return wallet is not None and bool(files_holding(Path(wallet), pem.strip().splitlines()[1]))


@pytest.mark.parametrize("with_ca", [False, True])
def test_oracle_over_tls_verifies_by_the_same_rule(with_ca: bool, temp_root: Path) -> None:
    kwargs = datasource_kwargs(_ds("oracle", tls=True, port=2484, ca_certificate=_PEM if with_ca else None))
    assert _oracle_over_tcps(kwargs)
    assert kwargs.get("ssl_server_dn_match", True) is True
    if with_ca:
        assert _oracle_trusts(kwargs, _PEM)


_TCPS_DESCRIPTOR = "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=h)(PORT=2484))(CONNECT_DATA=(SERVICE_NAME=s)))"


@pytest.mark.parametrize(
    "url", [f"oracle+oracledb://u:p@/?dsn={_TCPS_DESCRIPTOR}", f"oracle+oracledb://u:p@{_TCPS_DESCRIPTOR}"],
    ids=["descriptor-in-dsn", "descriptor-in-host"],
)
def test_an_oracle_tcps_descriptor_verifies_against_its_ca(url: str, temp_root: Path) -> None:
    ds = DatasourceConfig(name="raw", type="oracle", connection_string=url, ca_certificate=_PEM)
    assert _oracle_trusts(datasource_kwargs(ds), _PEM)


def test_spark_over_tls_verifies_against_the_trust_store() -> None:
    kwargs = datasource_kwargs(_ds("spark", tls=True, port=10001))
    assert kwargs["use_ssl"] is True
    assert kwargs["verify_cert"] is True
    assert kwargs.get("ca_cert") is None


def test_spark_over_tls_verifies_against_its_ca(temp_root: Path) -> None:
    kwargs = datasource_kwargs(_ds("spark", tls=True, port=10001, ca_certificate=_PEM))
    assert (kwargs["use_ssl"], kwargs["verify_cert"]) == (True, True)
    _assert_private_file(kwargs["ca_cert"], _PEM)


def test_a_raw_url_still_takes_the_ca(temp_root: Path) -> None:
    ds = DatasourceConfig(
        name="presto_raw", type="presto", connection_string="presto://u@presto.example:8443/c/s?protocol=https",
        ca_certificate=_PEM,
    )
    _assert_private_file(datasource_kwargs(ds)["requests_kwargs"]["verify"], _PEM)


# ---------------------------------------------------------------------------
# A raw URL that does not verify is refused; one that verifies is accepted
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("ds_type", "url"),
    [
        ("spark", "impala://h:10001/d?use_ssl=true"),
        ("spark", "impala://h:10001/d?use_ssl=true&verify_cert=false"),
        ("presto", "presto://u:p@h:8443/c/s?protocol=https&verify=false"),
        ("oracle", "oracle+oracledb://u:p@h:2484/?service_name=s&protocol=tcps&ssl_server_dn_match=false"),
        ("oracle", "oracle+oracledb://u:p@/?dsn=(DESCRIPTION=(ADDRESS=(PROTOCOL=tcps)(HOST=h)(PORT=2484))"
                   "(CONNECT_DATA=(SERVICE_NAME=s))(SECURITY=(SSL_SERVER_DN_MATCH=OFF)))"),
        ("oracle", "oracle+oracledb://u:p@/?dsn=(DESCRIPTION=(ADDRESS=(PROTOCOL=tcps)(HOST=h)(PORT=2484))"
                   "(CONNECT_DATA=(SERVICE_NAME=s))(SECURITY=(SSL_SERVER_DN_MATCH=1)))"),
        ("oracle", "oracle+oracledb://u:p@h:2484/?service_name=s&protocol=tcps&ssl_server_dn_match=1"),
        ("oracle", "oracle+oracledb://u:p@h:2484/?service_name=s&protocol=tcps&ssl_server_dn_match=enabled"),
        ("oracle", "oracle+oracledb://u:p@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=h)(PORT=2484))"
                   "(CONNECT_DATA=(SERVICE_NAME=s))(SECURITY=(SSL_SERVER_DN_MATCH=OFF)))"),
        ("spark", "impala://h:10001/d?use_ssl=enabled"),
        ("spark", "impala://h:10001/d?use_ssl=true&verify_cert=yes-please"),
    ],
    ids=["impala-ssl-bare", "impala-no-verify",
         "presto-verify-off", "oracle-dn-match-off", "oracle-descriptor-dn-match-off",
         "oracle-descriptor-dn-match-not-on", "oracle-dn-match-1", "oracle-dn-match-not-a-switch",
         "oracle-descriptor-in-host-dn-match-off", "impala-ssl-not-a-switch", "impala-verify-not-a-switch"],
)
def test_a_raw_url_that_does_not_verify_is_refused(ds_type: str, url: str) -> None:
    ds = DatasourceConfig(name="raw_tls", type=ds_type, connection_string=url)
    with pytest.raises(errors.DatasourceFieldError) as raised:
        engine_factory.get_engine(ds)
    assert (raised.value.datasource_name, raised.value.ds_type) == ("raw_tls", ds_type)
    assert {"tls", "ca_certificate"} <= set(raised.value.fields)
    assert "raw_tls" in str(raised.value)
    assert "p@" not in str(raised.value)


@pytest.mark.parametrize(
    ("ds_type", "url"),
    [
        ("spark", "impala://h:10001/d?use_ssl=true&verify_cert=true"),
        ("spark", "impala://h:10000/d"),
        ("presto", "presto://u:p@h:8443/c/s?protocol=https"),
        ("oracle", "oracle+oracledb://u:p@h:2484/?service_name=s&protocol=tcps"),
        ("oracle", "oracle+oracledb://u:p@/?dsn=(DESCRIPTION=(ADDRESS=(PROTOCOL=tcps)(HOST=h)(PORT=2484))"
                   "(CONNECT_DATA=(SERVICE_NAME=s))(SECURITY=(SSL_SERVER_DN_MATCH=ON)))"),
    ],
    ids=["impala-verifying", "impala-plain", "presto-https", "oracle-tcps", "oracle-descriptor-dn-match-on"],
)
def test_a_raw_url_that_verifies_is_accepted(ds_type: str, url: str) -> None:
    ds = DatasourceConfig(name="raw_tls", type=ds_type, connection_string=url)
    assert engine_factory.get_engine(ds) is not None


@pytest.mark.parametrize(
    ("query", "use_ssl", "verify_cert"),
    [("use_ssl=false&use_http_transport=false", False, False), ("use_ssl=0&verify_cert=no", False, False),
     ("use_ssl=true&verify_cert=true&use_http_transport=1", True, True), ("use_ssl=on&verify_cert=1", True, True)],
)
def test_impala_url_switches_reach_the_driver_as_booleans(query: str, use_ssl: bool, verify_cert: bool) -> None:
    kwargs = datasource_kwargs(DatasourceConfig(name="raw", type="spark", connection_string=f"impala://h:10001/d?{query}"))
    assert (kwargs["use_ssl"], kwargs["verify_cert"]) == (use_ssl, verify_cert)
    assert kwargs["use_http_transport"] is ("use_http_transport=1" in query)


def test_an_impala_url_transport_switch_that_is_not_a_switch_is_refused() -> None:
    ds = DatasourceConfig(name="raw", type="spark", connection_string="impala://h:10001/d?use_http_transport=yes-please")
    with pytest.raises(errors.DatasourceFieldError) as raised:
        engine_factory.get_engine(ds)
    assert "connection_string" in raised.value.fields


def test_presto_url_verifying_explicitly_connects_without_a_verify_argument() -> None:
    url = "presto://u:p@h:8443/c/s?protocol=https&verify=true"
    kwargs = datasource_kwargs(DatasourceConfig(name="raw", type="presto", connection_string=url))
    assert "verify" not in kwargs
    assert kwargs["requests_kwargs"].get("verify", True) is True


def test_a_raw_presto_url_with_a_password_over_http_is_refused() -> None:
    ds = DatasourceConfig(name="raw_pw", type="presto", connection_string="presto://u:pw@h:8080/c/s")
    with pytest.raises(errors.DatasourceFieldError) as raised:
        engine_factory.get_engine(ds)
    assert (raised.value.datasource_name, raised.value.ds_type) == ("raw_pw", "presto")
    assert {"password", "tls"} <= set(raised.value.fields)
    assert "pw@" not in str(raised.value)


def test_no_field_turns_verification_off() -> None:
    off = {"verify_cert": False, "check_hostname": False, "ssl_cert": "none", "verify": False, "insecure": True}
    assert not set(off) & set(DatasourceConfig.model_fields)


# ---------------------------------------------------------------------------
# The CA file lives with its engine
# ---------------------------------------------------------------------------


def _spark_tls(name: str = "spark_ds", pem: str = _PEM) -> DatasourceConfig:
    return _ds("spark", name=name, tls=True, port=10001, ca_certificate=pem)


def test_a_disposed_engine_still_verifies(temp_root: Path) -> None:
    engine = engine_factory.get_engine(_spark_tls())
    before = connect_kwargs(engine)["ca_cert"]
    engine.dispose()
    after = connect_kwargs(engine)["ca_cert"]
    assert after == before
    _assert_private_file(after, _PEM)


def test_the_ca_file_is_removed_when_its_engine_is_released(temp_root: Path) -> None:
    engine = engine_factory.get_engine(_spark_tls())
    assert len(files_holding(temp_root, _PEM)) == 1
    engine_factory.reset_cache()
    del engine
    gc.collect()
    assert files_holding(temp_root, _PEM) == []


def test_the_ca_file_is_removed_when_the_build_fails(temp_root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def _fail(**_k: Any) -> None:
        raise RuntimeError("build failed")

    monkeypatch.setattr(engine_factory, "_attach_session_overrides_listener", _fail)
    ds = _spark_tls()
    with pytest.raises(RuntimeError, match="build failed"):
        engine_factory.get_engine(ds)
    gc.collect()
    assert files_holding(temp_root, _PEM) == []


def test_the_ca_file_of_a_lost_build_race_is_removed(temp_root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ds = _spark_tls()
    real_build = engine_factory._build_engine
    raced: list[bool] = []

    def _racing_build(**kwargs: Any) -> Any:
        engine = real_build(**kwargs)
        if not raced:
            raced.append(True)
            engine_factory.get_engine(ds)  # a concurrent build wins the cache first
        return engine

    monkeypatch.setattr(engine_factory, "_build_engine", _racing_build)
    winner = engine_factory.get_engine(ds)
    gc.collect()
    held = files_holding(temp_root, _PEM)
    assert held == [Path(connect_kwargs(winner)["ca_cert"])]
    engine_factory.reset_cache()
    del winner
    gc.collect()
    assert files_holding(temp_root, _PEM) == []


def test_a_ca_file_shared_by_two_engines_outlives_the_first(temp_root: Path) -> None:
    first = engine_factory.get_engine(_spark_tls(name="a"))
    second = engine_factory.get_engine(_spark_tls(name="b").model_copy(update={"connect_timeout": 7}))
    assert first is not second
    assert connect_kwargs(first)["ca_cert"] == connect_kwargs(second)["ca_cert"]
    engine_factory.reset_cache()
    del first
    gc.collect()
    assert Path(connect_kwargs(second)["ca_cert"]).exists()
    del second
    gc.collect()
    assert files_holding(temp_root, _PEM) == []


# ---------------------------------------------------------------------------
# A changed connection setting builds a new engine
# ---------------------------------------------------------------------------


_PRINCIPAL = {"password": None, "client_id": "sp-id", "client_secret": "sp-secret-A"}

_CHANGES = [
    ("databricks", _PRINCIPAL, {"client_secret": "sp-secret-B"}),
    ("databricks", _PRINCIPAL, {"client_id": "sp-other"}),
    ("spark", {"tls": True, "ca_certificate": _PEM}, {"ca_certificate": _OTHER_PEM}),
    ("spark", {}, {"tls": True}),
    ("spark", {"transport": "http", "http_path": "a"}, {"http_path": "b"}),
    ("spark", {"transport": "http", "http_path": "a"}, {"transport": None, "http_path": None}),
    ("spark", {}, {"auth_mechanism": "nosasl"}),
    ("oracle", {"connect_timeout": 5}, {"connect_timeout": 7}),
    ("presto", {}, {"tls": True}),
]


@pytest.mark.usefixtures("temp_root")
@pytest.mark.parametrize(("ds_type", "base", "change"), _CHANGES, ids=lambda v: str(v) if isinstance(v, str) else None)
def test_a_changed_setting_builds_a_new_engine(ds_type: str, base: dict[str, Any], change: dict[str, Any]) -> None:
    before = _ds(ds_type, **base)
    after = _ds(ds_type, **{**base, **change})
    assert engine_factory.get_engine(before) is engine_factory.get_engine(_ds(ds_type, **base))
    assert engine_factory.get_engine(after) is not engine_factory.get_engine(before)


def test_a_changed_limit_builds_an_engine_with_the_new_limit() -> None:
    assert datasource_kwargs(_ds("oracle", connect_timeout=5))["tcp_connect_timeout"] == 5
    assert datasource_kwargs(_ds("oracle", connect_timeout=7))["tcp_connect_timeout"] == 7


def test_the_cache_key_holds_no_secret() -> None:
    ds = _ds("databricks", **_PRINCIPAL)
    spark = _ds("spark", tls=True, ca_certificate=_PEM)
    for key in (engine_factory.client_cache_key(ds), engine_factory.client_cache_key(spark)):
        assert "sp-secret-A" not in repr(key)
        assert _PEM.strip().splitlines()[1] not in repr(key)


def test_a_refused_tls_setting_names_no_value() -> None:
    ds = _ds("spark", ca_certificate=_PEM)
    with pytest.raises(errors.DatasourceFieldError) as raised:
        engine_factory.get_engine(ds)
    assert _PEM.strip().splitlines()[1] not in str(raised.value)
