"""The weekly Ossie drift check (the managed set at an upstream revision against the provenance), the corpus file list
and its byte identity, the harvest of upstream's validator test documents, and re-vendoring."""

from __future__ import annotations

import datetime
import hashlib
import http.client
import io
import json
import os
import re
import shutil
import subprocess
import tempfile
import types
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, cast

import pytest
import yaml

from scripts import ossie_harvest_plugin as plugin
from scripts import ossie_schema_drift as drift_check

SCHEMA = "core-spec/ossie-schema.json"
EXAMPLE = "examples/renamed_fields.yaml"
CORPUS = Path(__file__).parent / "fixtures" / "ossie_corpus"
PROVENANCE_PATH = CORPUS / "provenance.yaml"
PROVENANCE = yaml.safe_load(PROVENANCE_PATH.read_text(encoding="utf-8"))
HARVESTED = sorted((CORPUS / "harvested").glob("*.yaml"))
HARVESTED_CASES = sorted((CORPUS / "harvested" / "ontology").glob("*.yaml"))

ORDERS = {"version": "0.3.0.dev0", "name": "sales", "datasets": [{"name": "orders", "source": "db.orders"}]}


def _git_blob_sha(data: bytes) -> str:
    return hashlib.sha1(b"blob %d\0" % len(data) + data, usedforsecurity=False).hexdigest()


# --------------------------------------------------------------------------- #
# The drift check, over a fake GitHub
# --------------------------------------------------------------------------- #
API = "https://api.github.com/repos/apache/ossie"
RAW = "https://raw.githubusercontent.com/apache/ossie"
SHOP = "examples/shop.yaml"
LOCAL_SCHEMA = json.dumps({"type": "object", "properties": {"name": {"type": "string"}}}, indent=2).encode() + b"\n"
LOCAL: dict[str, bytes] = {SCHEMA: LOCAL_SCHEMA, SHOP: b"version: 0.3.0.dev0\nname: shop\n",
                           "compliance/query/a01_case.ost": b"executeExpand(SELECT 1);\n", "LICENSE": b"Apache\n"}
#: Upstream files the drift check never compares.
UNMANAGED = {"README.md": b"# Ossie\n", "website/index.md": b"# Site\n"}
SHA = "c1ea0dd4da25db1ee4602ac55c2ed85bfc361be6"
#: The newest release tag the fake upstream holds, naming ``SHA``.
TAG = "apache-ossie-0.3.0-incubating-rc1"
RELEASE = "apache-ossie-0.3.0-incubating"
RELEASE_SHA = "9d1e5c0ffee0ddba11ad5eedcafe0123456789ab"


def _ls_remote(tags: Mapping[str, str], *, annotated: Mapping[str, str] | None = None) -> str:
    """``git ls-remote --tags`` output: each lightweight tag → commit, each annotated tag → (tag object, peeled)."""
    lines = [f"{commit}\trefs/tags/{name}" for name, commit in tags.items()]
    for name, commit in (annotated or {}).items():
        lines += [f"{'a' * 40}\trefs/tags/{name}", f"{commit}\trefs/tags/{name}^{{}}"]
    return "\n".join(lines) + "\n"


def _upstream_tags(monkeypatch: pytest.MonkeyPatch, listing: str | BaseException) -> None:
    def fake() -> str:
        if isinstance(listing, BaseException):
            raise listing
        return listing

    monkeypatch.setattr(drift_check, "upstream_tags", fake, raising=False)


def _github(monkeypatch: pytest.MonkeyPatch, upstream: Mapping[str, bytes], *, ref: str = SHA,
            truncated: bool = False, tree: bytes | None = None,
            failing: Mapping[str, BaseException] | None = None,
            tags: str | None = None) -> list[tuple[str, str | None]]:
    """Serve ``upstream`` (path → bytes) as the tree and raw files at ``ref``, plus unmanaged files and directory
    entries, and ``tags`` (default: ``TAG`` naming ``SHA``) as upstream's tags; ``failing`` maps a URL to the error its
    request raises, ``tree`` replaces the tree body, and any other URL is a 404. Returns each request's (URL,
    Authorization header)."""
    _upstream_tags(monkeypatch, _ls_remote({TAG: SHA}) if tags is None else tags)
    files = {**upstream, **UNMANAGED}
    dirs = sorted({str(Path(p).parent) for p in files if "/" in p})
    entries = [{"path": d, "mode": "040000", "type": "tree", "sha": "0" * 40} for d in dirs]
    entries += [{"path": p, "mode": "100644", "type": "blob", "sha": _git_blob_sha(d), "size": len(d)}
                for p, d in files.items()]
    bodies = {f"{API}/git/trees/{ref}?recursive=1":
              tree if tree is not None else json.dumps({"sha": "f" * 40, "tree": entries,
                                                        "truncated": truncated}).encode(),
              **{f"{RAW}/{ref}/{p}": d for p, d in files.items()}}
    seen: list[tuple[str, str | None]] = []

    def urlopen(request: str | urllib.request.Request, *args: Any, **kwargs: Any) -> io.BytesIO:
        url = request.full_url if isinstance(request, urllib.request.Request) else request
        auth = request.get_header("Authorization") if isinstance(request, urllib.request.Request) else None
        seen.append((url, auth))
        if failing and url in failing:
            raise failing[url]
        if url in bodies:
            return io.BytesIO(bodies[url])
        raise urllib.error.HTTPError(url, 404, "Not Found", hdrs=http.client.HTTPMessage(), fp=None)

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    return seen


def _local(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, files: Mapping[str, bytes] = LOCAL, *,
           listed: Mapping[str, bytes] | None = None, tag: str | None = TAG) -> Path:
    """A corpus holding ``files`` whose provenance pins ``SHA`` (and ``tag``) and lists ``listed`` (default:
    ``files``), as the script's corpus."""
    corpus = tmp_path / "corpus"
    for path, data in files.items():
        (corpus / path).parent.mkdir(parents=True, exist_ok=True)
        (corpus / path).write_bytes(data)
    provenance: dict[str, Any] = {"repository": "apache/ossie", "commit": SHA, "committed": "2026-12-14"}
    if tag is not None:
        provenance["tag"] = tag
    provenance |= {"harvested": "harvested/",
                   "files": {p: _git_blob_sha(d) for p, d in (files if listed is None else listed).items()}}
    (corpus / "provenance.yaml").write_text(yaml.safe_dump(provenance, sort_keys=False), encoding="utf-8")
    monkeypatch.setattr(drift_check, "ROOT", tmp_path)
    monkeypatch.setattr(drift_check, "CORPUS", corpus)
    monkeypatch.setattr(drift_check, "PROVENANCE", corpus / "provenance.yaml")
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    return corpus


def _check(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str]:
    """The drift check's exit code and its stdout and stderr."""
    code = drift_check.cli(list(args))
    captured = capsys.readouterr()
    return code, captured.out + captured.err


def test_files_come_from_the_provenance() -> None:
    assert PROVENANCE["repository"] == "apache/ossie"
    assert drift_check.PROVENANCE == PROVENANCE_PATH
    files = dict(drift_check.vendored_files())
    assert files == {up: CORPUS / up for up in PROVENANCE["files"]}
    assert SCHEMA in files
    assert len([p for p in files if p.startswith("examples/")]) == 17
    assert all(path.is_file() for path in files.values())


def test_workflow_installs_pyyaml_from_a_wheel() -> None:
    workflow = yaml.safe_load((drift_check.ROOT / ".github" / "workflows" / "ossie-schema-drift.yml").read_text(encoding="utf-8"))
    commands = [step.get("run", "") for step in workflow["jobs"]["drift"]["steps"]]
    assert any("--only-binary :all:" in c and "PyYAML==" in c for c in commands)
    assert "python scripts/ossie_schema_drift.py" in commands


def test_workflow_passes_the_github_token_to_the_check() -> None:
    workflow = yaml.safe_load((drift_check.ROOT / ".github" / "workflows" / "ossie-schema-drift.yml").read_text(encoding="utf-8"))
    (step,) = [s for s in workflow["jobs"]["drift"]["steps"] if s.get("run") == "python scripts/ossie_schema_drift.py"]
    assert step["env"]["GITHUB_TOKEN"] == "${{ github.token }}"


def test_reformatted_schema_is_not_drift() -> None:
    schema = json.loads((CORPUS / SCHEMA).read_bytes())
    assert drift_check.drift(vendored=schema, upstream=json.loads(json.dumps(schema, sort_keys=True))) == []


def test_identical_upstream_exits_clean(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                        capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path)
    seen = _github(monkeypatch, LOCAL)
    assert _check(capsys)[0] == drift_check.EXIT_SAME
    assert not [url for url, _ in seen if url.startswith(RAW)], "an unchanged blob is never fetched"


def test_the_vendored_corpus_matches_a_tree_of_its_own_blobs(monkeypatch: pytest.MonkeyPatch,
                                                             capsys: pytest.CaptureFixture[str]) -> None:
    upstream = {p: (CORPUS / p).read_bytes() for p in PROVENANCE["files"]}
    _github(monkeypatch, upstream, ref=PROVENANCE["commit"])
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    code, out = _check(capsys, "--ref", PROVENANCE["commit"])
    assert code == drift_check.EXIT_SAME, out


def test_the_check_reads_the_newest_release_tag_unless_a_revision_is_named(monkeypatch: pytest.MonkeyPatch,
                                                                          tmp_path: Path,
                                                                          capsys: pytest.CaptureFixture[str]) -> None:
    """A named revision."""
    _local(monkeypatch, tmp_path)
    changed = {**LOCAL, SHOP: LOCAL[SHOP] + b"description: d\n"}
    seen = _github(monkeypatch, changed)
    assert _check(capsys)[0] == drift_check.EXIT_DRIFT
    assert [url for url, _ in seen if not url.startswith(f"{API}/commits")] == [
        f"{API}/git/trees/{SHA}?recursive=1", f"{RAW}/{SHA}/{SHOP}"]
    seen = _github(monkeypatch, changed, ref="main", tags="")
    assert _check(capsys, "--ref", "main")[0] == drift_check.EXIT_DRIFT
    assert [url for url, _ in seen if not url.startswith(f"{API}/commits")] == [
        f"{API}/git/trees/main?recursive=1", f"{RAW}/main/{SHOP}"]


def test_a_newer_release_tag_is_drift(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                      capsys: pytest.CaptureFixture[str]) -> None:
    """A newer release tag."""
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, LOCAL, ref=RELEASE_SHA, tags=_ls_remote({TAG: SHA, RELEASE: RELEASE_SHA}))
    code, out = _check(capsys)
    assert code == drift_check.EXIT_DRIFT, out
    assert RELEASE in out
    assert TAG in out


def test_the_pinned_release_tag_is_not_drift_whatever_main_holds(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                                 capsys: pytest.CaptureFixture[str]) -> None:
    """The pinned release tag."""
    _local(monkeypatch, tmp_path)
    seen = _github(monkeypatch, LOCAL, tags=_ls_remote({"osi-0.1.1-rc1": "1" * 40, TAG: SHA}))
    code, out = _check(capsys)
    assert code == drift_check.EXIT_SAME, out
    assert not [url for url, _ in seen if "/main" in url]


def test_an_untagged_provenance_is_drift_against_a_release_tag(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                               capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path, tag=None)
    _github(monkeypatch, LOCAL)
    code, out = _check(capsys)
    assert code == drift_check.EXIT_DRIFT
    assert TAG in out


@pytest.mark.parametrize("listing", [
    pytest.param("", id="no-tags"),
    pytest.param(_ls_remote({"nightly": SHA, "0.3": SHA, "osi-0.3.0-rc": SHA}), id="no-version-tag"),
])
def test_no_release_tag_is_a_fetch_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                           capsys: pytest.CaptureFixture[str], listing: str) -> None:
    """No release tag fails the fetch."""
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, LOCAL, tags=listing)
    assert _check(capsys)[0] == drift_check.EXIT_FETCH == 2


@pytest.mark.parametrize("error", [OSError("no route to host"),
                                   subprocess.CalledProcessError(128, ["git", "ls-remote"])], ids=["os", "git"])
def test_a_failed_tag_listing_is_a_fetch_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                 capsys: pytest.CaptureFixture[str], error: Exception) -> None:
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, LOCAL)
    _upstream_tags(monkeypatch, error)
    assert _check(capsys)[0] == drift_check.EXIT_FETCH


# --------------------------------------------------------------------------- #
# Release-tag resolution
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("tags", "annotated", "newest"), [
    pytest.param({"osi-0.1.1-rc1": SHA}, {}, ("osi-0.1.1-rc1", SHA), id="osi-0.1.1-rc1"),
    pytest.param({"osi-0.1.1-rc1": "1" * 40, TAG: SHA}, {}, (TAG, SHA), id="rc1"),
    pytest.param({"osi-0.1.1-rc1": "1" * 40, TAG: SHA, RELEASE: RELEASE_SHA}, {}, (RELEASE, RELEASE_SHA),
                 id="release-above-its-rc"),
    pytest.param({"0.3.0-rc1": "1" * 40, "0.3.0-rc2": SHA}, {}, ("0.3.0-rc2", SHA), id="rc-number"),
    pytest.param({"0.3.0": "1" * 40, "0.4.0-rc1": SHA}, {}, ("0.4.0-rc1", SHA), id="newer-version-rc"),
    pytest.param({"0.10.0": SHA, "0.9.0": "1" * 40}, {}, ("0.10.0", SHA), id="numeric-order"),
    pytest.param({}, {TAG: SHA}, (TAG, SHA), id="annotated-peeled"),
    pytest.param({"nightly": "1" * 40, "0.3.0-beta1": "1" * 40, TAG: SHA}, {}, (TAG, SHA), id="unparseable-ignored"),
])
def test_the_newest_release_tag(tags: dict[str, str], annotated: dict[str, str], newest: tuple[str, str]) -> None:
    assert drift_check.newest_release(drift_check.release_tags(_ls_remote(tags, annotated=annotated))) == newest


def test_no_qualifying_tag_has_no_newest_release() -> None:
    assert drift_check.newest_release(drift_check.release_tags(_ls_remote({"nightly": SHA}))) is None


def test_the_cli_names_the_newest_release_tag_and_its_commit(monkeypatch: pytest.MonkeyPatch,
                                                             capsys: pytest.CaptureFixture[str]) -> None:
    _upstream_tags(monkeypatch, _ls_remote({TAG: "1" * 40, RELEASE: RELEASE_SHA}))
    code, out = _check(capsys, "--newest-release")
    assert code == drift_check.EXIT_SAME
    assert out.split() == [RELEASE, RELEASE_SHA]


def test_the_cli_fails_the_fetch_without_a_release_tag(monkeypatch: pytest.MonkeyPatch,
                                                       capsys: pytest.CaptureFixture[str]) -> None:
    _upstream_tags(monkeypatch, "")
    assert _check(capsys, "--newest-release")[0] == drift_check.EXIT_FETCH


def test_a_file_upstream_removed_is_drift(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                          capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, {p: d for p, d in LOCAL.items() if p != SHOP})
    code, out = _check(capsys)
    assert code == drift_check.EXIT_DRIFT
    assert f"Upstream removed {SHOP}" in out


@pytest.mark.parametrize("added", ["examples/people.yaml", "compliance/query/a02_case.ost",
                                   "core-spec/extended_metadata.md", "core-spec/grammar/OssieExpression.g4",
                                   "extensions/function_mappings.md"])
def test_a_file_upstream_added_under_a_managed_path_is_drift(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                             capsys: pytest.CaptureFixture[str], added: str) -> None:
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, {**LOCAL, added: b"new\n"})
    code, out = _check(capsys)
    assert code == drift_check.EXIT_DRIFT
    assert f"Upstream added {added}" in out


def test_upstream_files_outside_the_managed_set_are_not_drift(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                              capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, {**LOCAL, "extensions/vendors.md": b"# Vendors\n", "core-spec/notes.md": b"# Notes\n"})
    assert _check(capsys)[0] == drift_check.EXIT_SAME


def test_a_changed_file_reports_its_diff(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                         capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, {**LOCAL, SHOP: LOCAL[SHOP] + b"  - name: brand_new_metric\n"})
    code, out = _check(capsys)
    assert code == drift_check.EXIT_DRIFT
    assert f"Upstream {SHOP} drifted from" in out
    assert any(line.startswith("+") and "brand_new_metric" in line for line in out.splitlines())


def test_a_changed_schema_reports_the_diff(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                           capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path)
    changed = json.loads(LOCAL_SCHEMA)
    changed["properties"]["new_prop"] = {"type": "string"}
    _github(monkeypatch, {**LOCAL, SCHEMA: json.dumps(changed).encode()})
    code, out = _check(capsys)
    assert code == drift_check.EXIT_DRIFT
    assert any(line.startswith("+") and "new_prop" in line for line in out.splitlines())


def test_a_reformatted_schema_is_not_drift(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                           capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, {**LOCAL, SCHEMA: json.dumps(json.loads(LOCAL_SCHEMA), sort_keys=True).encode()})
    assert _check(capsys)[0] == drift_check.EXIT_SAME


@pytest.mark.parametrize("upstream", [
    pytest.param(lambda data: data.rstrip(b"\n"), id="final-newline-removed"),
    pytest.param(lambda data: data + b"\n", id="final-newline-added"),
    pytest.param(lambda data: data.replace(b"\n", b"\r\n"), id="crlf"),
])
def test_line_ending_change_is_drift(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                    capsys: pytest.CaptureFixture[str], upstream: Callable[[bytes], bytes]) -> None:
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, {**LOCAL, SHOP: upstream(LOCAL[SHOP])})
    assert _check(capsys)[0] == drift_check.EXIT_DRIFT


def test_a_vendored_file_missing_locally_is_drift(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                  capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path, {p: d for p, d in LOCAL.items() if p != SHOP}, listed=LOCAL)
    _github(monkeypatch, LOCAL)
    code, out = _check(capsys)
    assert code == drift_check.EXIT_DRIFT
    assert f"Vendored {SHOP} is missing from the corpus" in out


@pytest.mark.parametrize("failure", [
    pytest.param({"truncated": True}, id="truncated-tree"),
    pytest.param({"tree": b"{not json"}, id="malformed-tree"),
    pytest.param({"failing": {f"{API}/git/trees/{SHA}?recursive=1": urllib.error.HTTPError(
        f"{API}/git/trees/{SHA}", 403, "rate limit exceeded", hdrs=http.client.HTTPMessage(), fp=None)}},
        id="tree-http-error"),
    pytest.param({"failing": {f"{API}/git/trees/{SHA}?recursive=1": urllib.error.URLError("no route to host")}},
                 id="tree-url-error"),
])
def test_a_failed_tree_request_is_a_fetch_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                  capsys: pytest.CaptureFixture[str], failure: dict[str, Any]) -> None:
    """An upstream request fails."""
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, LOCAL, **failure)
    assert _check(capsys)[0] == drift_check.EXIT_FETCH


def test_an_unknown_revision_is_a_fetch_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, LOCAL)
    assert _check(capsys, "--ref", "no-such-branch")[0] == drift_check.EXIT_FETCH


@pytest.mark.parametrize("error", [
    urllib.error.URLError("no route to host"),
    http.client.IncompleteRead(b"{"),
], ids=["url-error", "incomplete-read"])
def test_a_failed_fetch_of_a_changed_file_is_a_fetch_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                             capsys: pytest.CaptureFixture[str],
                                                             error: Exception) -> None:
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, {**LOCAL, SCHEMA: b'{"type": "array"}\n'}, failing={f"{RAW}/{SHA}/{SCHEMA}": error})
    assert _check(capsys)[0] == drift_check.EXIT_FETCH


def test_an_undecodable_changed_file_is_a_fetch_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                        capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path)
    _github(monkeypatch, {**LOCAL, SHOP: b"\xff\xfe"})
    assert _check(capsys)[0] == drift_check.EXIT_FETCH


def test_the_token_authenticates_api_requests_only(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                   capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path)
    monkeypatch.setenv("GITHUB_TOKEN", "t0ken")
    seen = _github(monkeypatch, {**LOCAL, SHOP: LOCAL[SHOP] + b"description: d\n"})
    assert _check(capsys)[0] == drift_check.EXIT_DRIFT
    assert {auth for url, auth in seen if url.startswith("https://api.github.com/")} == {"Bearer t0ken"}
    assert {auth for url, auth in seen if url.startswith(RAW)} == {None}


def test_no_token_sends_no_authorization(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                         capsys: pytest.CaptureFixture[str]) -> None:
    _local(monkeypatch, tmp_path)
    seen = _github(monkeypatch, {**LOCAL, SHOP: LOCAL[SHOP] + b"description: d\n"})
    assert _check(capsys)[0] == drift_check.EXIT_DRIFT
    assert seen
    assert {auth for _, auth in seen} == {None}


# --------------------------------------------------------------------------- #
# The corpus file list and its byte identity
# --------------------------------------------------------------------------- #
def test_every_vendored_file_is_byte_identical_to_its_upstream_blob() -> None:
    mismatched = [path for path, sha in PROVENANCE["files"].items() if _git_blob_sha((CORPUS / path).read_bytes()) != sha]
    assert mismatched == []


def test_the_provenance_pins_one_commit_and_notes_the_harvest() -> None:
    """One commit."""
    assert re.fullmatch(r"[0-9a-f]{40}", PROVENANCE["commit"])
    assert set(PROVENANCE) - {"tag"} == {"repository", "commit", "committed", "harvested", "files"}
    assert PROVENANCE.get("tag") is None or drift_check.release_tags(f"{PROVENANCE['commit']}\trefs/tags/"
                                                                     f"{PROVENANCE['tag']}\n")
    assert PROVENANCE["harvested"] == "harvested/"
    assert not any(path.startswith("harvested/") for path in PROVENANCE["files"])


def test_the_managed_set_holds_the_new_spec_files() -> None:
    assert {"core-spec/extended_metadata.md", "extensions/function_mappings.md"} <= set(drift_check.MANAGED_FILES)
    assert "core-spec/grammar/" in drift_check.MANAGED_DIRS


def test_the_corpus_vendors_the_new_spec_files() -> None:
    """The new spec files are vendored."""
    files = set(PROVENANCE["files"])
    assert {"core-spec/extended_metadata.md", "extensions/function_mappings.md"} <= files
    assert {"core-spec/grammar/OssieExpression.g4", "core-spec/grammar/README.md"} <= files


def test_the_corpus_lists_every_semantic_model_source_and_the_oracles() -> None:
    files = set(PROVENANCE["files"])
    assert {"examples/flights.semantic_model.yaml", "examples/renamed_fields.yaml",
            "examples/sap_business_partner.semantic_model.yaml", "examples/tpcds_semantic_model.yaml"} <= files
    rungs = {p.split("/")[2] for p in files if p.startswith("compliance/portability/m") and p.endswith(".ossie.yaml")}
    assert rungs == {f"m{i}" for i in range(9)}
    assert {"compliance/portability/manifest.yaml", "compliance/portability/grader/grade.py",
            "compliance/wide_table/retail/retail_model.ossie.yaml", "compliance/wide_table/retail/retail.sql",
            "compliance/wide_table/stores/stores_model.ossie.yaml",
            "compliance/wide_table/stores/stores_ambiguous_model.ossie.yaml", "compliance/wide_table/stores/stores.sql",
            "compliance/query/scott/scott_model.ossie.yaml", "validation/validate.py",
            "python/src/ossie/_loading.py", SCHEMA} <= files
    cases = {p.split("/")[2] for p in files if p.startswith("compliance/wide_table/") and p.endswith(".ost")
             and p.count("/") == 2}
    assert {c for c in cases if c.startswith("a")}
    assert {c for c in cases if c.startswith("e")}
    assert not any(p.startswith("compliance/wide_table/cases/") for p in files)


def test_every_vendored_file_is_in_the_provenance() -> None:
    """No stale file survives a re-vendor."""
    on_disk = {p.relative_to(CORPUS).as_posix() for p in CORPUS.rglob("*")
               if p.is_file() and "__pycache__" not in p.parts}
    unlisted = {p for p in on_disk if p != PROVENANCE_PATH.name and not p.startswith("harvested/")}
    assert unlisted - set(PROVENANCE["files"]) == set()


def test_harvested_documents_are_named_by_their_canonical_hash() -> None:
    assert HARVESTED
    for path in HARVESTED:
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert plugin.is_semantic_model(document), path.name
        key = plugin.canonical_json(document)
        assert key is not None
        assert path.stem == hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]


# --------------------------------------------------------------------------- #
# The harvest step
# --------------------------------------------------------------------------- #
def test_script_dependencies_read_the_validator_header() -> None:
    deps = drift_check.script_dependencies(CORPUS / "validation" / "validate.py")
    assert {"jsonschema>=4.26.0", "pyyaml>=6.0.3", "sqlglot>=30.29.0"} <= set(deps)


def test_script_dependencies_refuse_a_script_without_a_header(tmp_path: Path) -> None:
    script = tmp_path / "plain.py"
    script.write_text("print('hi')\n", encoding="utf-8")
    with pytest.raises(ValueError, match="inline script metadata"):
        drift_check.script_dependencies(script)


def test_the_harvest_runs_upstream_validator_tests_under_uv_with_the_plugin() -> None:
    command = drift_check.harvest_command(CORPUS, uv="/bin/uv")
    assert command[:3] == ["/bin/uv", "run", "--no-project"]
    withs = [command[i + 1] for i, arg in enumerate(command) if arg == "--with"]
    assert "pytest" in withs
    assert "sqlglot>=30.29.0" in withs
    assert command[command.index("-p"):command.index("-p") + 2] == ["-p", drift_check.HARVEST_PLUGIN]
    assert str(CORPUS / "validation" / "test_validate.py") in command
    assert str(CORPUS / "validation" / "tests") in command


def _fake_uv(monkeypatch: pytest.MonkeyPatch, *, returncode: int, written: dict[str, str]) -> list[dict[str, str]]:
    """A uv on PATH whose run writes ``written`` into the plugin's output directory; returns the envs it saw."""
    envs: list[dict[str, str]] = []

    def fake_run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        env = kwargs["env"]
        envs.append(env)
        out = Path(env[plugin.ENV_OUT])
        plugin.write_harvest(written, out)
        return subprocess.CompletedProcess(command, returncode, stdout="ran", stderr="boom")

    monkeypatch.setattr(drift_check.shutil, "which", lambda name: "/bin/uv")
    monkeypatch.setattr(drift_check.subprocess, "run", fake_run)
    return envs


def test_the_harvest_replaces_the_output_with_the_staged_documents(monkeypatch: pytest.MonkeyPatch,
                                                                   tmp_path: Path) -> None:
    out = tmp_path / "harvested"
    out.mkdir()
    (out / "stale.yaml").write_text("old\n", encoding="utf-8")
    envs = _fake_uv(monkeypatch, returncode=0, written={"aaa.yaml": "a\n", "bbb.yaml": "b\n"})
    assert drift_check.harvest(checkout=CORPUS, out=out) == drift_check.EXIT_SAME
    assert sorted(p.name for p in out.iterdir()) == ["aaa.yaml", "bbb.yaml"]
    assert envs[0][plugin.ENV_VALIDATE] == str(CORPUS / "validation" / "validate.py")
    assert envs[0]["PYTHONDONTWRITEBYTECODE"] == "1"


def test_the_harvest_writes_the_ontology_cases_beside_the_documents(monkeypatch: pytest.MonkeyPatch,
                                                                     tmp_path: Path) -> None:
    out = tmp_path / "harvested"
    (out / "ontology").mkdir(parents=True)
    (out / "ontology" / "stale.yaml").write_text("old\n", encoding="utf-8")

    def fake_run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        staged = Path(kwargs["env"][plugin.ENV_OUT])
        plugin.write_harvest({"aaa.yaml": "a\n"}, staged)
        plugin.write_harvest({"ccc.yaml": "c\n"}, staged / "ontology")
        return subprocess.CompletedProcess(command, 0, stdout="ran", stderr="")

    monkeypatch.setattr(drift_check.shutil, "which", lambda name: "/bin/uv")
    monkeypatch.setattr(drift_check.subprocess, "run", fake_run)
    assert drift_check.harvest(checkout=CORPUS, out=out) == drift_check.EXIT_SAME
    assert sorted(p.relative_to(out).as_posix() for p in out.rglob("*.yaml")) == ["aaa.yaml", "ontology/ccc.yaml"]


@pytest.mark.parametrize(("returncode", "written"), [
    pytest.param(1, {"aaa.yaml": "a\n"}, id="an-upstream-test-failed"),
    pytest.param(2, {"aaa.yaml": "a\n"}, id="pytest-could-not-run"),
    pytest.param(0, {}, id="nothing-harvested"),
])
def test_a_failed_harvest_keeps_the_output(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, returncode: int,
                                           written: dict[str, str]) -> None:
    out = tmp_path / "harvested"
    out.mkdir()
    (out / "kept.yaml").write_text("old\n", encoding="utf-8")
    _fake_uv(monkeypatch, returncode=returncode, written=written)
    assert drift_check.harvest(checkout=CORPUS, out=out) == drift_check.EXIT_HARVEST
    assert [p.name for p in out.iterdir()] == ["kept.yaml"]


def test_the_harvest_without_uv_fails_loudly(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                            capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(drift_check.shutil, "which", lambda name: None)
    assert drift_check.harvest(checkout=CORPUS, out=tmp_path / "out") == drift_check.EXIT_HARVEST
    assert "uv" in capsys.readouterr().err


def test_the_cli_dispatches_the_harvest(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls: list[tuple[Path, Path]] = []
    monkeypatch.setattr(drift_check, "harvest", lambda *, checkout, out: calls.append((checkout, out)) or 0)
    monkeypatch.setattr(drift_check, "main", lambda *args, **kwargs: 7)
    assert drift_check.cli(["--harvest", str(tmp_path)]) == 0
    assert calls == [(tmp_path.resolve(), drift_check.HARVESTED.resolve())]
    assert drift_check.cli([]) == 7


# --------------------------------------------------------------------------- #
# The harvest plugin, over a fake validate module
# --------------------------------------------------------------------------- #
class _Warning(str):
    pass


def _fake_validate(*, findings: Callable[[dict[str, Any]], list[str]], schema: Path) -> types.ModuleType:
    module = types.ModuleType("fake_validate")
    module.ValidationWarning = _Warning  # type: ignore[attr-defined]
    module.default_schema_path = lambda: schema  # type: ignore[attr-defined]
    module.validate_document = lambda data, schema, base=None, vendors=None: findings(data)  # type: ignore[attr-defined]
    return module


def test_wrap_captures_copies_of_semantic_model_documents_only(tmp_path: Path) -> None:
    module = _fake_validate(findings=lambda data: ["[Schema] boom"], schema=tmp_path / "s.json")
    sink: list[dict[str, Any]] = []
    assert plugin.wrap(module, sink) is True
    assert plugin.wrap(module, sink) is False
    document = json.loads(json.dumps(ORDERS))
    assert module.validate_document(document, {}) == ["[Schema] boom"]
    module.validate_document({"ontology": {}}, {})
    module.validate_document(["datasets"], {})
    document["name"] = "mutated"
    assert sink == [ORDERS]


MAPPING = {"version": "0.3.0.dev0", "name": "m", "ontology_ref": {"name": "o", "iri": "./o.yaml"},
           "semantic_model_ref": {"name": "s", "iri": "https://example.org/s.yaml"},
           "concept_mappings": [{"concept": "A", "object_mappings": [{"expression": "t.a"}]}]}


def test_wrap_captures_ontology_and_mapping_cases_with_their_referenced_files(tmp_path: Path) -> None:
    (tmp_path / "o.yaml").write_text("name: o\n", encoding="utf-8")
    module = _fake_validate(findings=lambda data: [], schema=tmp_path / "s.json")
    sink: list[dict[str, Any]] = []
    cases: list[dict[str, Any]] = []
    assert plugin.wrap(module, sink, cases) is True
    module.validate_document({"version": "0.3.0.dev0", "name": "o", "concepts": []}, {})
    module.validate_document(MAPPING, {}, tmp_path)
    module.validate_document({**MAPPING, "ontology_ref": {"name": "o", "iri": str(tmp_path / "o.yaml")}}, {})
    module.validate_document(ORDERS, {})
    assert sink == [ORDERS]
    assert cases == [{"document": {"version": "0.3.0.dev0", "name": "o", "concepts": []}, "files": {}},
                     {"document": MAPPING, "files": {"./o.yaml": "name: o\n"}}]


def _required_roots(schema: str) -> dict[str, Any]:
    """A document of exactly the vendored ``schema``'s required root keys, each a placeholder of its type."""
    loaded = json.loads((CORPUS / schema).read_text(encoding="utf-8"))
    placeholders = {"string": "x", "array": []}
    out: dict[str, Any] = {}
    for key in loaded["required"]:
        prop = loaded["properties"][key]
        out[key] = prop["const"] if "const" in prop else placeholders.get(prop.get("type"), {})
    return out


@pytest.mark.parametrize("schema", plugin.ONTOLOGY_SCHEMA_IDS)
def test_wrap_captures_a_document_of_each_ontology_schemas_required_roots(tmp_path: Path, schema: str) -> None:
    document = _required_roots(schema)
    assert document["version"] == "0.3.0.dev0"
    module = _fake_validate(findings=lambda data: [], schema=tmp_path / "s.json")
    cases: list[dict[str, Any]] = []
    assert plugin.wrap(module, [], cases) is True
    module.validate_document(document, {})
    assert cases == [{"document": document, "files": {}}]


def test_wrap_does_not_capture_a_pre_030_ontology_document(tmp_path: Path) -> None:
    module = _fake_validate(findings=lambda data: [], schema=tmp_path / "s.json")
    cases: list[dict[str, Any]] = []
    plugin.wrap(module, [], cases)
    module.validate_document({"version": "0.3.0.dev0", "name": "o", "ontology": [{"name": "A"}]}, {})
    assert cases == []


def test_schema_validation_outside_validate_document_captures_ontology_cases(tmp_path: Path) -> None:
    class FakeValidator:
        def __init__(self, schema: dict[str, Any]) -> None:
            self.schema = schema

        def iter_errors(self, instance: Any) -> list[str]:
            return []

    cases: list[dict[str, Any]] = []
    assert plugin.wrap_schema_validator(FakeValidator, cases) is True
    assert plugin.wrap_schema_validator(FakeValidator, cases) is False
    ontology_root = FakeValidator({"$id": "https://github.com/apache/ossie/ontology/ontology.json"})
    ontology_root.iter_errors({"name": "o", "concepts": []})
    FakeValidator({"$ref": "https://github.com/apache/ossie/ontology/ontology.json#/$defs/X"}).iter_errors(
        {"name": "sub", "concepts": []})
    module = _fake_validate(findings=lambda data: ontology_root.iter_errors(data), schema=tmp_path / "s.json")
    plugin.wrap(module, [], [])
    module.validate_document({"name": "inside", "concepts": []}, {})
    assert cases == [{"document": {"name": "o", "concepts": []}, "files": {}}]


def test_harvested_ontology_cases_are_named_by_their_canonical_hash() -> None:
    assert len(HARVESTED_CASES) > 100
    for path in HARVESTED_CASES:
        case = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert set(case) == {"document", "files"}, path.name
        assert plugin.is_ontology_case(case["document"]), path.name
        key = plugin.canonical_json(case)
        assert key is not None
        assert path.stem == hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]


def test_the_harvest_holds_ontology_and_mapping_cases_of_the_vendored_version() -> None:
    """Spec scenario: The harvest holds 0.3.0 ontology and mapping cases."""
    documents = [yaml.safe_load(path.read_text(encoding="utf-8"))["document"] for path in HARVESTED_CASES]
    for root, schema in (("concepts", "ontology/ontology.json"), ("concept_mappings", "ontology/mapping.json")):
        version = json.loads((CORPUS / schema).read_text(encoding="utf-8"))["properties"]["version"]["const"]
        assert version == "0.3.0.dev0"
        assert any(root in d and d.get("version") == version for d in documents), root
    strays = [p.name for p, d in zip(HARVESTED_CASES, documents, strict=True)
              if not ("concepts" in d or "concept_mappings" in d)]
    assert strays == []


def test_the_corpus_vendors_the_ontology_schemas() -> None:
    assert {"ontology/ontology.json", "ontology/mapping.json", "ontology/ontology.md"} <= set(PROVENANCE["files"])


def test_the_full_check_accepts_warnings_only(tmp_path: Path) -> None:
    schema = tmp_path / "s.json"
    schema.write_text("{}", encoding="utf-8")
    outcomes: dict[str, Callable[[], list[str]]] = {
        "clean": lambda: [], "warned": lambda: [_Warning("[SQL] Warning: probe")],
        "failed": lambda: [_Warning("w"), "[Reference] bad"], "raised": lambda: [][0],
    }
    accepted = plugin.full_check(_fake_validate(findings=lambda data: outcomes[data["name"]](), schema=schema))
    assert {name: accepted({**ORDERS, "name": name}) for name in outcomes} == {
        "clean": True, "warned": True, "failed": False, "raised": False}


def test_harvest_texts_dedup_by_canonical_json_whatever_the_order() -> None:
    reordered = {"datasets": ORDERS["datasets"], "name": "sales", "version": "0.3.0.dev0"}
    other = {**ORDERS, "name": "other"}
    dated = {**ORDERS, "name": "dated", "datasets": [{**ORDERS["datasets"][0], "at": datetime.date(2026, 1, 1)}]}
    rejected = {**ORDERS, "name": "rejected"}
    docs = [ORDERS, reordered, other, dated, rejected]

    def accepted(document: dict[str, Any]) -> bool:
        return document["name"] != "rejected"

    forward = plugin.harvest_texts(docs, accepted=accepted)
    assert forward == plugin.harvest_texts(list(reversed(docs)), accepted=accepted)
    key = plugin.canonical_json(ORDERS)
    assert key is not None
    assert f"{hashlib.sha256(key.encode()).hexdigest()[:12]}.yaml" in forward
    assert len(forward) == 2
    assert all(yaml.safe_load(text)["name"] in {"sales", "other"} for text in forward.values())
    assert list(forward) == sorted(forward)


def test_write_harvest_replaces_stale_documents(tmp_path: Path) -> None:
    (tmp_path / "old.yaml").write_text("x\n", encoding="utf-8")
    (tmp_path / "README").write_text("keep\n", encoding="utf-8")
    plugin.write_harvest({"new.yaml": "y\n"}, tmp_path)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["README", "new.yaml"]
    assert (tmp_path / "new.yaml").read_text(encoding="utf-8") == "y\n"


def test_the_session_hooks_wrap_test_modules_and_write_accepted_documents(monkeypatch: pytest.MonkeyPatch,
                                                                         tmp_path: Path) -> None:
    schema = tmp_path / "schema.json"
    schema.write_text("{}", encoding="utf-8")
    validate_py = tmp_path / "validate.py"
    validate_py.write_text(
        "from pathlib import Path\n"
        "class ValidationWarning(str):\n    pass\n"
        f"def default_schema_path():\n    return Path({str(schema)!r})\n"
        "def validate_document(data, schema, base=None, vendors=None):\n"
        "    return ['[Reference] bad'] if data['name'] == 'bad' else []\n",
        encoding="utf-8")
    monkeypatch.setattr(plugin, "_captured", [])
    monkeypatch.delitem(plugin.sys.modules, "validate", raising=False)
    test_module = types.SimpleNamespace(_VALIDATE=plugin.load_validator(validate_py))
    other_module = types.SimpleNamespace()
    session = types.SimpleNamespace(items=[types.SimpleNamespace(module=test_module),
                                           types.SimpleNamespace(module=test_module),
                                           types.SimpleNamespace(module=other_module)])
    plugin.pytest_collection_finish(cast(pytest.Session, session))
    test_module._VALIDATE.validate_document(ORDERS, {})
    test_module._VALIDATE.validate_document({**ORDERS, "name": "bad"}, {})
    out = tmp_path / "out"
    monkeypatch.setenv(plugin.ENV_OUT, str(out))
    monkeypatch.setenv(plugin.ENV_VALIDATE, str(validate_py))
    plugin.pytest_sessionfinish(cast(pytest.Session, session), 0)
    written = [yaml.safe_load(p.read_text(encoding="utf-8")) for p in out.glob("*.yaml")]
    assert written == [ORDERS]


# --------------------------------------------------------------------------- #
# Re-vendoring from an apache/ossie checkout
# --------------------------------------------------------------------------- #
SPEC_TEXT = ("core-spec/spec.md", "core-spec/spec.yaml", "core-spec/expression_language.md",
             "core-spec/extended_metadata.md", "core-spec/relational_semantics.md", "core-spec/wide_table_semantics.md",
             "core-spec/spec_layers.md", "extensions/function_mappings.md")
EXPRESSION_FIXTURES = ("compliance/expressions/valid.txt", "compliance/expressions/invalid.txt")
CHECKOUT_FILES: dict[str, bytes] = {
    "LICENSE": b"Apache License\n",
    "NOTICE": b"Apache Ossie\n",
    SCHEMA: b'{"type": "object"}\n',
    "core-spec/spec.md": b"# Spec\r\nCRLF kept\r\n",
    "core-spec/spec.yaml": b"spec: 1\n",
    "core-spec/expression_language.md": b"# Expressions",
    "core-spec/extended_metadata.md": b"# Extended metadata\n",
    "core-spec/grammar/OssieExpression.g4": b"grammar OssieExpression;\n",
    "core-spec/grammar/tests/test_expression_grammar.py": b"def test_x(): pass\n",
    "extensions/function_mappings.md": b"# Function mappings\n",
    "core-spec/relational_semantics.md": b"# Relational\n",
    "core-spec/wide_table_semantics.md": b"# Wide table\n",
    "core-spec/spec_layers.md": b"# Layers\n",
    "compliance/expressions/valid.txt": b"SUM(amount)\n",
    "compliance/expressions/invalid.txt": b"1 +\n",
    "examples/shop.yaml": b"version: 0.3.0.dev0\nname: shop\n",
    "validation/validate.py": b"# validator\n",
    "python/src/ossie/_loading.py": b"# loader\n",
    "ontology/ontology.json": b'{"type": "object"}\n',
    "ontology/mapping.json": b'{"type": "object"}\n',
    "ontology/ontology.md": b"# Ontology\n",
}
COMMIT_DATE = "2026-11-21T10:00:00+00:00"


def _git(cwd: Path, *args: str) -> str:
    env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com", "GIT_COMMITTER_NAME": "t",
           "GIT_COMMITTER_EMAIL": "t@example.com", "GIT_AUTHOR_DATE": COMMIT_DATE, "GIT_COMMITTER_DATE": COMMIT_DATE}
    return subprocess.run(["git", "-c", "core.autocrlf=false", *args], cwd=cwd, env=env, check=True,
                          capture_output=True, text=True).stdout.strip()


def _checkout(root: Path, files: dict[str, bytes], *, links: dict[str, Path] | None = None) -> Path:
    """A throwaway git repo holding ``files`` (and symlinks ``links``), committed once."""
    root.mkdir(parents=True)
    _git(root, "init", "-q")
    for path, data in files.items():
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_bytes(data)
    for path, target in (links or {}).items():
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).symlink_to(target)
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", "snapshot")
    return root


def _corpus(root: Path, *, listed: dict[str, bytes], local: dict[str, bytes] | None = None) -> Path:
    """A previous corpus whose provenance lists ``listed``, plus unlisted ``local`` fixtures and one harvested file."""
    for path, data in {**listed, **(local or {}), "harvested/old.yaml": b"old: 1\n"}.items():
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_bytes(data)
    provenance = {"repository": "apache/ossie", "commit": "0" * 40, "committed": "2026-01-01",
                  "harvested": "harvested/", "files": {p: _git_blob_sha(d) for p, d in listed.items()}}
    (root / "provenance.yaml").write_text(yaml.safe_dump(provenance, sort_keys=False), encoding="utf-8")
    return root


def _tree(root: Path) -> dict[str, bytes]:
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}


def _fake_harvest(monkeypatch: pytest.MonkeyPatch, *, code: int = 0) -> list[Path]:
    """``harvest`` writing one document into its ``out``; returns the checkouts it was called with."""
    seen: list[Path] = []

    def fake(*, checkout: Path, out: Path) -> int:
        seen.append(checkout)
        if code == drift_check.EXIT_SAME:
            out.mkdir(parents=True, exist_ok=True)
            for stale in out.glob("*.yaml"):
                stale.unlink()
            (out / "abc123def456.yaml").write_text("version: 0.3.0.dev0\n", encoding="utf-8")
        return code

    monkeypatch.setattr(drift_check, "harvest", fake)
    return seen


def _vendor(checkout: Path, corpus: Path) -> int:
    return drift_check.cli(["--vendor", str(checkout), "--out", str(corpus)])


def test_vendor_carries_the_ontology_cases(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={})
    (corpus / "harvested" / "ontology").mkdir()
    (corpus / "harvested" / "ontology" / "stale.yaml").write_text("old\n", encoding="utf-8")

    def fake(*, checkout: Path, out: Path) -> int:
        plugin.write_harvest({"abc123def456.yaml": "version: 0.3.0.dev0\n"}, out)
        plugin.write_harvest({"fedcba654321.yaml": "document: {}\n"}, out / "ontology")
        return drift_check.EXIT_SAME

    monkeypatch.setattr(drift_check, "harvest", fake)
    assert _vendor(checkout, corpus) == drift_check.EXIT_SAME
    assert sorted(p for p in _tree(corpus) if p.startswith("harvested/")) == [
        "harvested/abc123def456.yaml", "harvested/ontology/fedcba654321.yaml"]


def test_vendor_copies_the_managed_files_byte_for_byte(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", {**CHECKOUT_FILES, **UNMANAGED})
    corpus = _corpus(tmp_path / "corpus", listed={"examples/shop.yaml": b"old\n"})
    seen = _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_SAME
    tree = _tree(corpus)
    assert {p: tree.get(p) for p in CHECKOUT_FILES} == CHECKOUT_FILES
    assert not set(UNMANAGED) & set(tree)
    assert [p.resolve() for p in seen] == [checkout.resolve()]
    assert sorted(p for p in tree if p.startswith("harvested/")) == ["harvested/abc123def456.yaml"]


def test_vendor_writes_provenance_with_computed_blob_shas(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={})
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_SAME
    provenance = yaml.safe_load((corpus / "provenance.yaml").read_text(encoding="utf-8"))
    assert provenance["repository"] == "apache/ossie"
    assert provenance["commit"] == _git(checkout, "rev-parse", "HEAD")
    assert str(provenance["committed"]) == "2026-11-21"
    assert provenance["harvested"] == "harvested/"
    assert provenance["files"] == {p: _git(checkout, "hash-object", p) for p in CHECKOUT_FILES}
    assert {*SPEC_TEXT, *EXPRESSION_FIXTURES} <= set(provenance["files"])


@pytest.mark.parametrize("annotated", [False, True], ids=["lightweight", "annotated"])
def test_vendor_at_a_release_tag_records_the_tag(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                 annotated: bool) -> None:
    """A release tag is recorded."""
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    _git(checkout, "tag", "nightly")
    _git(checkout, "tag", *(["-a", "-m", "rc1"] if annotated else []), TAG)
    corpus = _corpus(tmp_path / "corpus", listed={})
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_SAME
    provenance = yaml.safe_load((corpus / "provenance.yaml").read_text(encoding="utf-8"))
    assert (provenance["tag"], provenance["commit"]) == (TAG, _git(checkout, "rev-parse", "HEAD"))


def test_vendor_at_an_untagged_commit_records_no_tag(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    _git(checkout, "tag", "nightly")
    corpus = _corpus(tmp_path / "corpus", listed={})
    yaml_text = (corpus / "provenance.yaml").read_text(encoding="utf-8")
    (corpus / "provenance.yaml").write_text(yaml_text.replace("commit:", f"tag: {TAG}\ncommit:", 1), encoding="utf-8")
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_SAME
    assert "tag" not in yaml.safe_load((corpus / "provenance.yaml").read_text(encoding="utf-8"))


def test_vendor_drops_a_previous_scoped_record(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={})
    provenance = yaml.safe_load((corpus / "provenance.yaml").read_text(encoding="utf-8"))
    provenance["scoped"] = [{"commit": "1" * 40, "committed": "2026-12-01", "paths": ["compliance/query/"]}]
    (corpus / "provenance.yaml").write_text(yaml.safe_dump(provenance, sort_keys=False), encoding="utf-8")
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_SAME
    written = yaml.safe_load((corpus / "provenance.yaml").read_text(encoding="utf-8"))
    assert set(written) == {"repository", "commit", "committed", "harvested", "files"}


def test_a_partial_vendor_is_refused_by_the_cli(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={SHOP: b"old\n"})
    before = _tree(corpus)
    _fake_harvest(monkeypatch)
    argv = ["--vendor", str(checkout), "--out", str(corpus), "--only", "compliance/query/"]
    with pytest.raises(SystemExit) as exited:
        drift_check.cli(argv)
    assert exited.value.code == 2
    assert _tree(corpus) == before


def test_vendor_removes_only_files_the_previous_provenance_listed(monkeypatch: pytest.MonkeyPatch,
                                                                 tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={"examples/gone.yaml": b"gone\n", "examples/shop.yaml": b"old\n"},
                     local={"examples/local_only.yaml": b"mine\n", "README.local": b"notes\n"})
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_SAME
    tree = _tree(corpus)
    assert "examples/gone.yaml" not in tree
    assert tree["examples/local_only.yaml"] == b"mine\n"
    assert tree["README.local"] == b"notes\n"
    assert "examples/gone.yaml" not in yaml.safe_load((corpus / "provenance.yaml").read_text(encoding="utf-8"))["files"]


def test_a_failed_harvest_keeps_the_corpus(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Spec scenario: A failed re-vendor keeps the corpus."""
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={"examples/gone.yaml": b"gone\n", "examples/shop.yaml": b"old\n"})
    before = _tree(corpus)
    _fake_harvest(monkeypatch, code=drift_check.EXIT_HARVEST)
    assert _vendor(checkout, corpus) != drift_check.EXIT_SAME
    assert _tree(corpus) == before


def test_vendor_refuses_a_provenance_path_escaping_the_corpus(monkeypatch: pytest.MonkeyPatch,
                                                             tmp_path: Path) -> None:
    outside = tmp_path / "escape.txt"
    outside.write_bytes(b"precious\n")
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={"examples/shop.yaml": b"old\n"})
    provenance = yaml.safe_load((corpus / "provenance.yaml").read_text(encoding="utf-8"))
    provenance["files"]["../escape.txt"] = _git_blob_sha(b"precious\n")
    (corpus / "provenance.yaml").write_text(yaml.safe_dump(provenance, sort_keys=False), encoding="utf-8")
    before = _tree(corpus)
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) != drift_check.EXIT_SAME
    assert outside.read_bytes() == b"precious\n"
    assert _tree(corpus) == before


def test_vendor_refuses_a_checkout_link_escaping_the_checkout(monkeypatch: pytest.MonkeyPatch,
                                                             tmp_path: Path) -> None:
    secret = tmp_path / "secret.txt"
    secret.write_bytes(b"secret\n")
    files = {p: d for p, d in CHECKOUT_FILES.items() if p != "validation/validate.py"}
    checkout = _checkout(tmp_path / "ossie", files, links={"validation/validate.py": secret})
    corpus = _corpus(tmp_path / "corpus", listed={"examples/shop.yaml": b"old\n"})
    before = _tree(corpus)
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) != drift_check.EXIT_SAME
    assert _tree(corpus) == before


def test_vendor_refuses_a_checkout_missing_a_managed_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", {p: d for p, d in CHECKOUT_FILES.items() if p != "core-spec/spec.md"})
    corpus = _corpus(tmp_path / "corpus", listed={"examples/shop.yaml": b"old\n"})
    before = _tree(corpus)
    seen = _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_VENDOR
    assert seen == []
    assert _tree(corpus) == before


def test_vendor_refuses_a_checkout_with_uncommitted_managed_changes(monkeypatch: pytest.MonkeyPatch,
                                                                     tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    (checkout / "examples" / "shop.yaml").write_bytes(b"edited\n")
    corpus = _corpus(tmp_path / "corpus", listed={"examples/shop.yaml": b"old\n"})
    before = _tree(corpus)
    seen = _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_VENDOR
    assert seen == []
    assert _tree(corpus) == before


def test_vendor_refuses_a_checkout_with_a_staged_deletion(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    _git(checkout, "rm", "-q", "examples/shop.yaml")
    corpus = _corpus(tmp_path / "corpus", listed={"examples/shop.yaml": b"old\n"})
    before = _tree(corpus)
    seen = _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_VENDOR
    assert seen == []
    assert _tree(corpus) == before


def test_vendor_copies_head_blobs_through_line_ending_conversion(monkeypatch: pytest.MonkeyPatch,
                                                                 tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    _git(checkout, "config", "core.autocrlf", "true")
    for path in CHECKOUT_FILES:
        (checkout / path).unlink()
    subprocess.run(["git", "checkout", "--", "."], cwd=checkout, check=True, capture_output=True)
    assert (checkout / "core-spec" / "spec.yaml").read_bytes() == b"spec: 1\r\n"
    corpus = _corpus(tmp_path / "corpus", listed={})
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_SAME
    tree = _tree(corpus)
    assert {p: tree.get(p) for p in CHECKOUT_FILES} == CHECKOUT_FILES


def _backup_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """The directory the re-vendor's backup temp directory is redirected to."""
    saved = tmp_path / "saved"
    saved.mkdir()
    real_mkdtemp = tempfile.mkdtemp
    monkeypatch.setattr(tempfile, "mkdtemp", lambda *args, **kwargs: str(saved)
                        if kwargs.get("prefix") == "ossie-vendor-backup-" else real_mkdtemp(*args, **kwargs))
    return saved


def test_a_successful_vendor_leaves_no_backup(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={"examples/shop.yaml": b"old\n"})
    saved = _backup_dir(monkeypatch, tmp_path)
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_SAME
    assert not saved.exists()


def test_a_failed_backup_leaves_the_corpus_untouched(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                     capsys: pytest.CaptureFixture[str]) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={"examples/shop.yaml": b"old\n"})
    before = _tree(corpus)
    saved = _backup_dir(monkeypatch, tmp_path)
    _fake_harvest(monkeypatch)
    real = Path.write_bytes

    def failing(self: Path, data: bytes) -> int:
        if self.is_relative_to(saved):
            raise OSError("disk full")
        return real(self, data)

    monkeypatch.setattr(Path, "write_bytes", failing)
    assert _vendor(checkout, corpus) == drift_check.EXIT_VENDOR
    assert "could not back up the corpus" in capsys.readouterr().err
    assert _tree(corpus) == before
    assert not saved.exists()


def test_an_uncreatable_backup_directory_leaves_the_corpus_untouched(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                                     capsys: pytest.CaptureFixture[str]) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={"examples/shop.yaml": b"old\n"})
    before = _tree(corpus)
    real_mkdtemp = tempfile.mkdtemp

    def failing(*args: Any, **kwargs: Any) -> str:
        if kwargs.get("prefix") == "ossie-vendor-backup-":
            raise OSError("no space")
        return real_mkdtemp(*args, **kwargs)

    monkeypatch.setattr(tempfile, "mkdtemp", failing)
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_VENDOR
    assert "Re-vendor refused: could not back up the corpus" in capsys.readouterr().err
    assert _tree(corpus) == before


def test_a_backup_that_cannot_be_removed_is_named(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                  capsys: pytest.CaptureFixture[str]) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={"examples/shop.yaml": b"old\n"})
    saved = _backup_dir(monkeypatch, tmp_path)
    _fake_harvest(monkeypatch)

    real_rmtree = shutil.rmtree

    def stuck(path: Any, *args: Any, **kwargs: Any) -> None:
        if Path(path) == saved:
            raise OSError("busy")
        real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(shutil, "rmtree", stuck)
    assert _vendor(checkout, corpus) == drift_check.EXIT_SAME
    assert f"Could not remove the corpus backup {saved}" in capsys.readouterr().err


def test_a_failed_rollback_saves_the_backups_and_says_so(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                         capsys: pytest.CaptureFixture[str]) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={"examples/shop.yaml": b"old\n"})
    saved = _backup_dir(monkeypatch, tmp_path)
    _fake_harvest(monkeypatch)
    real = Path.write_bytes

    def failing(self: Path, data: bytes) -> int:
        if self.is_relative_to(corpus) and (data == CHECKOUT_FILES["validation/validate.py"] or data == b"old\n"):
            raise OSError("disk full")
        return real(self, data)

    monkeypatch.setattr(Path, "write_bytes", failing)
    assert _vendor(checkout, corpus) == drift_check.EXIT_VENDOR
    err = capsys.readouterr().err
    assert "NOT fully rolled back" in err
    assert "examples/shop.yaml" in err
    assert str(saved) in err
    assert (saved / "examples" / "shop.yaml").read_bytes() == b"old\n"


def test_vendor_refuses_a_destination_link_escaping_the_corpus(monkeypatch: pytest.MonkeyPatch,
                                                              tmp_path: Path) -> None:
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={})
    (corpus / "examples").symlink_to(elsewhere, target_is_directory=True)
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_VENDOR
    assert list(elsewhere.iterdir()) == []


def test_vendor_refuses_a_harvested_link_escaping_the_corpus(monkeypatch: pytest.MonkeyPatch,
                                                             tmp_path: Path) -> None:
    outside = tmp_path / "outside.yaml"
    outside.write_bytes(b"precious\n")
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={})
    (corpus / "harvested" / "abc123def456.yaml").symlink_to(outside)
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_VENDOR
    assert outside.read_bytes() == b"precious\n"


def test_a_failed_write_rolls_the_corpus_back(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", CHECKOUT_FILES)
    corpus = _corpus(tmp_path / "corpus", listed={"examples/gone.yaml": b"gone\n", "examples/shop.yaml": b"old\n"})
    before = _tree(corpus)
    _fake_harvest(monkeypatch)
    real = Path.write_bytes

    def failing(self: Path, data: bytes) -> int:
        if self.name == "validate.py" and data == CHECKOUT_FILES["validation/validate.py"]:
            raise OSError("disk full")
        return real(self, data)

    monkeypatch.setattr(Path, "write_bytes", failing)
    assert _vendor(checkout, corpus) == drift_check.EXIT_VENDOR
    assert _tree(corpus) == before
    assert not (corpus / "core-spec").exists()


def test_the_corpus_vendors_the_spec_text_and_expression_fixtures() -> None:
    assert {*SPEC_TEXT, *EXPRESSION_FIXTURES} <= set(PROVENANCE["files"])


def test_ci_runs_the_agg_shape_tests_on_the_newest_sqlglot() -> None:
    workflow = yaml.safe_load((drift_check.ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"))
    steps = workflow["jobs"]["sqlglot-latest"]["steps"]
    commands = [step.get("run", "") for step in steps]
    assert any("pip install --upgrade" in c and "sqlglot[c]" in c for c in commands)
    assert any("pytest" in c and "tests/test_dev2394_agg_shapes.py" in c for c in commands)


# --------------------------------------------------------------------------- #
# Re-vendoring also writes the schema copies the package ships
# --------------------------------------------------------------------------- #
#: Packaged schema file name → the managed upstream file it copies.
PACKAGED = {"ossie-schema.json": SCHEMA, "ontology.json": "ontology/ontology.json", "mapping.json": "ontology/mapping.json"}
SCHEMA_CHECKOUT: dict[str, bytes] = {
    **CHECKOUT_FILES,
    SCHEMA: b'{"title": "core"}\n',
    "ontology/ontology.json": b'{"title": "ontology"}\n',
    "ontology/mapping.json": b'{"title": "mapping"}\n',
}
PACKAGE_BEFORE: dict[str, bytes] = {**{name: b'{"old": true}\n' for name in PACKAGED}, "notes.local": b"mine\n"}
PACKAGE_AFTER: dict[str, bytes] = {**{name: SCHEMA_CHECKOUT[up] for name, up in PACKAGED.items()}, "notes.local": b"mine\n"}


def _roots(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *, default: Path | None = None) -> tuple[Path, Path]:
    """A previous corpus and a packaged schema directory under ``tmp_path``, with the script's default roots pointed at
    ``default`` (the corpus unless given) and at the directory, so no run reaches the repository's own."""
    corpus = _corpus(tmp_path / "corpus", listed={"examples/gone.yaml": b"gone\n", "examples/shop.yaml": b"old\n"})
    package = tmp_path / "package" / "schemas"
    package.mkdir(parents=True)
    for name, data in PACKAGE_BEFORE.items():
        (package / name).write_bytes(data)
    default = default or corpus
    monkeypatch.setattr(drift_check, "CORPUS", default)
    monkeypatch.setattr(drift_check, "PROVENANCE", default / "provenance.yaml")
    monkeypatch.setattr(drift_check, "HARVESTED", default / "harvested")
    monkeypatch.setattr(drift_check, "PACKAGED_SCHEMAS", package)
    return corpus, package


def test_a_default_vendor_writes_the_packaged_schema_copies(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", SCHEMA_CHECKOUT)
    corpus, package = _roots(monkeypatch, tmp_path)
    _fake_harvest(monkeypatch)
    assert drift_check.cli(["--vendor", str(checkout)]) == drift_check.EXIT_SAME
    assert _tree(package) == PACKAGE_AFTER
    tree = _tree(corpus)
    assert {p: tree.get(p) for p in SCHEMA_CHECKOUT} == SCHEMA_CHECKOUT


def test_a_vendor_into_another_directory_leaves_the_packaged_schemas(monkeypatch: pytest.MonkeyPatch,
                                                                    tmp_path: Path) -> None:
    checkout = _checkout(tmp_path / "ossie", SCHEMA_CHECKOUT)
    corpus, package = _roots(monkeypatch, tmp_path, default=tmp_path / "default_corpus")
    _fake_harvest(monkeypatch)
    assert _vendor(checkout, corpus) == drift_check.EXIT_SAME
    assert _tree(corpus)[SCHEMA] == SCHEMA_CHECKOUT[SCHEMA]
    assert _tree(package) == PACKAGE_BEFORE
    assert not (tmp_path / "default_corpus").exists()


def test_vendor_refuses_a_packaged_schema_link_escaping_the_package(monkeypatch: pytest.MonkeyPatch,
                                                                   tmp_path: Path) -> None:
    outside = tmp_path / "outside.json"
    outside.write_bytes(b"precious\n")
    checkout = _checkout(tmp_path / "ossie", SCHEMA_CHECKOUT)
    corpus, package = _roots(monkeypatch, tmp_path)
    (package / "mapping.json").unlink()
    (package / "mapping.json").symlink_to(outside)
    before = _tree(corpus)
    _fake_harvest(monkeypatch)
    assert drift_check.cli(["--vendor", str(checkout)]) == drift_check.EXIT_VENDOR
    assert outside.read_bytes() == b"precious\n"
    assert _tree(corpus) == before
    assert {name: (package / name).read_bytes() for name in ("ossie-schema.json", "ontology.json")} == {
        name: PACKAGE_BEFORE[name] for name in ("ossie-schema.json", "ontology.json")}


@pytest.mark.parametrize("failing_path", [
    "package/schemas/ossie-schema.json", "package/schemas/ontology.json", "package/schemas/mapping.json",
    "corpus/validation/validate.py", "corpus/provenance.yaml",
])
def test_a_failed_write_in_either_root_rolls_both_back(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                       failing_path: str) -> None:
    """The provenance is the corpus's last write and each packaged copy fails in turn, so whichever root is written
    first, one case fails after it was touched."""
    checkout = _checkout(tmp_path / "ossie", SCHEMA_CHECKOUT)
    corpus, package = _roots(monkeypatch, tmp_path)
    before = _tree(corpus)
    _fake_harvest(monkeypatch)
    target = tmp_path / failing_path
    previous = target.read_bytes() if target.is_file() else None
    real = Path.write_bytes
    attempts: list[Path] = []

    def failing(self: Path, data: bytes) -> int:
        if self == target and data != previous:
            attempts.append(self)
            raise OSError("disk full")
        return real(self, data)

    monkeypatch.setattr(Path, "write_bytes", failing)
    assert drift_check.cli(["--vendor", str(checkout)]) == drift_check.EXIT_VENDOR
    assert attempts == [target]
    assert _tree(corpus) == before
    assert _tree(package) == PACKAGE_BEFORE


# --------------------------------------------------------------------------- #
# The vendored query cases
# --------------------------------------------------------------------------- #
def test_the_query_cases_and_layer2_spec_are_vendored_at_the_one_commit() -> None:
    assert {"compliance/query/e01_semantic_model_not_a_relation.ost", "compliance/query/join_without_measures.ost",
            "compliance/query/dayofweek_iso.ost", "compliance/query/greatest_least_null.ost",
            "compliance/query/numeric_semantics.ost", "core-spec/relational_semantics.md"} <= set(PROVENANCE["files"])
