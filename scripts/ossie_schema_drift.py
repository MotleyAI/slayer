"""Compare the vendored Ossie corpus with upstream, and harvest upstream's validator test documents.

Run weekly by `.github/workflows/ossie-schema-drift.yml`: compares the provenance with the managed files of upstream's
git tree at `--ref` (default: the newest release tag), reporting each added, removed, changed or locally missing file,
and a newest release tag other than the one the provenance names. `GITHUB_TOKEN`, when set, authenticates the API
requests. Exit 0 = no drift, 1 = drift (each file named, diffs printed), 2 = an upstream request failed, listed an
incomplete tree, or upstream has no release tag.

`--newest-release` prints upstream's newest release tag and the commit it names. Exit 0, or 2 as above.

`--harvest <checkout> [--out DIR]` runs upstream `validation/test_validate.py` and `validation/tests/` through
`uv run` with `ossie_harvest_plugin.py`, writing every semantic-model document they pass to `validate_document` and
upstream accepts to DIR (default: the corpus `harvested/`), and every ontology and mapping case they validate to
DIR/ontology/. Exit 0 = harvested, 3 = the harvest failed.

`--vendor <checkout> [--out DIR]` re-vendors the corpus (default DIR: the corpus) from an apache/ossie checkout: copies
every managed file byte for byte, harvests, then swaps the snapshot in and writes the provenance last, naming the release
tag of the checked-out commit if it has one; a vendor into the default corpus also writes the schema copies the package
ships. Exit 0 = vendored, 3 = the harvest failed, 4 = refused
(a path escaping the checkout, the corpus or the package schemas, a missing or uncommitted managed file) or a write
failed (rolled back).
"""

import argparse
import difflib
import hashlib
import http.client
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import urllib.request
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

REPO = "apache/ossie"
SCHEMA_PATH = "core-spec/ossie-schema.json"
ROOT = Path(__file__).resolve().parent.parent
CORPUS = ROOT / "tests" / "fixtures" / "ossie_corpus"
PROVENANCE = CORPUS / "provenance.yaml"
HARVESTED = CORPUS / "harvested"
PACKAGED_SCHEMAS = ROOT / "slayer" / "ontology" / "schemas"
# Packaged schema file → the managed upstream file it copies.
PACKAGED_COPIES = {"ossie-schema.json": SCHEMA_PATH, "ontology.json": "ontology/ontology.json",
                   "mapping.json": "ontology/mapping.json"}
HARVESTED_ONTOLOGY = "ontology"
HARVEST_PLUGIN = "ossie_harvest_plugin"
HARVEST_TESTS = ("validation/test_validate.py", "validation/tests")
API = f"https://api.github.com/repos/{REPO}"
GIT_URL = f"https://github.com/{REPO}.git"
#: A release tag: ``[<prefix>-]X.Y.Z[-incubating][-rcN]``.
RELEASE_TAG = re.compile(r"(?:\S*-)?(\d+)\.(\d+)\.(\d+)(?:-incubating)?(?:-rc(\d+))?")
TIMEOUT = 60.0
HARVEST_TIMEOUT = 1800
_YAML_FILES = "*.yaml"

EXIT_SAME, EXIT_DRIFT, EXIT_FETCH, EXIT_HARVEST, EXIT_VENDOR = 0, 1, 2, 3, 4

# The managed file set: these files, plus every tracked file under these directories.
MANAGED_FILES = (
    "LICENSE", "NOTICE", SCHEMA_PATH, "core-spec/spec.md", "core-spec/spec.yaml", "core-spec/expression_language.md",
    "core-spec/extended_metadata.md", "core-spec/relational_semantics.md", "core-spec/wide_table_semantics.md",
    "core-spec/spec_layers.md", "extensions/function_mappings.md", "compliance/expressions/valid.txt",
    "compliance/expressions/invalid.txt", "validation/validate.py", "python/src/ossie/_loading.py",
    "ontology/ontology.json", "ontology/mapping.json", "ontology/ontology.md",
)
MANAGED_DIRS = ("examples/", "core-spec/grammar/", "compliance/portability/", "compliance/wide_table/",
                "compliance/query/")
PROVENANCE_HEADER = (
    "# Provenance of the vendored apache/ossie corpus (byte-identical copies at upstream paths, relative to this"
    " directory).\n# Each file maps to its upstream git blob sha; harvested/ holds documents harvested from upstream"
    " validation/tests.\n# Written by `python scripts/ossie_schema_drift.py --vendor <checkout>`.\n"
)


def raw_url(path: str, ref: str = "main") -> str:
    """The raw URL of ``path`` at upstream ``ref``."""
    return f"https://raw.githubusercontent.com/{REPO}/{ref}/{path}"


def tree_url(ref: str) -> str:
    """The recursive git tree listing of upstream ``ref``."""
    return f"{API}/git/trees/{ref}?recursive=1"


def vendored_files() -> list[tuple[str, Path]]:
    """(upstream path, vendored path) for every file the provenance lists; the corpus keeps upstream's layout."""
    return [(upstream, CORPUS / upstream) for upstream in _listed()]


def _listed() -> dict[str, str]:
    return _provenance()["files"]


def canonical(schema: Any) -> list[str]:
    """Key-sorted, indented JSON lines, so formatting never reads as drift."""
    return json.dumps(schema, sort_keys=True, indent=2).splitlines()


def drift(*, vendored: Any, upstream: Any) -> list[str]:
    """Unified diff of the canonical forms; empty when the schemas agree."""
    return _diff(canonical(vendored), canonical(upstream))


def _diff(vendored: list[str], upstream: list[str]) -> list[str]:
    return list(difflib.unified_diff(vendored, upstream, fromfile="vendored", tofile="upstream", lineterm=""))


def _get_text(url: str) -> str:
    request = urllib.request.Request(url)
    token = os.environ.get("GITHUB_TOKEN")
    if token and url.startswith("https://api.github.com/"):
        request.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(request, timeout=TIMEOUT) as response:  # noqa: S310 — fixed https URLs
        return response.read().decode("utf-8")


# OSError: URL, timeout and connection errors; ValueError: bad JSON or UTF-8, an incomplete listing; HTTPException: a
# truncated body.
_FETCH_ERRORS = (OSError, ValueError, http.client.HTTPException)


def _upstream_sha(ref: str) -> str:
    """The commit ``ref`` names, or ``unknown``; informational only."""
    try:
        commits = json.loads(_get_text(f"{API}/commits?per_page=1&sha={ref}"))
    except _FETCH_ERRORS:
        return "unknown"
    return commits[0]["sha"] if isinstance(commits, list) and commits else "unknown"


def upstream_tags() -> str:
    """``git ls-remote --tags`` of upstream; OSError or SubprocessError when it fails."""
    return subprocess.run(["git", "ls-remote", "--tags", GIT_URL], check=True, capture_output=True, text=True,
                          timeout=TIMEOUT).stdout


def release_tags(listing: str) -> dict[str, str]:
    """Each release tag of an ``ls-remote --tags`` listing and the commit it names (an annotated tag peeled)."""
    out: dict[str, str] = {}
    peeled: set[str] = set()
    for line in listing.splitlines():
        sha, _, ref = line.partition("\t")
        name = ref.removeprefix("refs/tags/")
        is_peeled = name.endswith("^{}")
        name = name.removesuffix("^{}")
        if RELEASE_TAG.fullmatch(name) and (is_peeled or name not in peeled):
            out[name] = sha
            if is_peeled:
                peeled.add(name)
    return out


def _version(tag: str) -> tuple[int, int, int, int, int]:
    """``tag``'s order: version, then a release above its release candidates, then the candidate number."""
    match = RELEASE_TAG.fullmatch(tag)
    assert match is not None
    major, minor, patch, rc = match.groups()
    return int(major), int(minor), int(patch), rc is None, int(rc or 0)


def newest_release(tags: dict[str, str]) -> tuple[str, str] | None:
    """The newest release tag and its commit, if any."""
    if not tags:
        return None
    newest = max(tags, key=_version)
    return newest, tags[newest]


def _resolve_newest() -> tuple[str, str] | None:
    """Upstream's newest release tag and commit; None (reported) when the listing fails or holds no release tag."""
    try:
        newest = newest_release(release_tags(upstream_tags()))
    except (OSError, subprocess.SubprocessError) as exc:
        print(f"Could not list upstream's tags: {exc}", file=sys.stderr)
        return None
    if newest is None:
        print("Upstream has no release tag.", file=sys.stderr)
    return newest


def upstream_blobs(ref: str) -> dict[str, str]:
    """Each managed upstream file at ``ref`` and its blob sha; ValueError when the listing is incomplete."""
    listing = json.loads(_get_text(tree_url(ref)))
    if not isinstance(listing, dict) or listing.get("truncated") is not False or not isinstance(listing.get("tree"),
                                                                                                    list):
        raise ValueError(f"incomplete tree listing of {ref}")
    return {entry["path"]: entry["sha"] for entry in listing["tree"]
            if entry.get("type") == "blob" and _is_managed(entry["path"])}


def _file_drift(upstream_path: str, local: Path, upstream_text: str) -> list[str]:
    vendored_text = local.read_bytes().decode("utf-8")
    if upstream_path == SCHEMA_PATH:
        return drift(vendored=json.loads(vendored_text), upstream=json.loads(upstream_text))
    if vendored_text == upstream_text:
        return []
    return _diff(vendored_text.splitlines(), upstream_text.splitlines()) or ["Line endings differ."]


def _provenance() -> dict[str, Any]:
    return yaml.safe_load(PROVENANCE.read_text(encoding="utf-8"))


def _release_ref() -> tuple[str, list[str]] | None:
    """The newest release tag's commit, with a finding when that tag is not the pinned one; None on a fetch failure."""
    newest = _resolve_newest()
    if newest is None:
        return None
    tag, commit = newest
    pinned = _provenance().get("tag")
    print(f"Upstream {REPO}@{commit} ({tag})")
    if tag == pinned:
        return commit, []
    return commit, [f"Upstream's newest release tag {tag} is not the pinned {pinned or 'untagged commit'}"]


def _content_drift(*, listed: dict[str, str], upstream: dict[str, str], ref: str) -> tuple[list[str], bool]:
    """The vendored files whose upstream content at ``ref`` differs (each diff printed), and whether a fetch failed."""
    drifted, failed = [], False
    for path in sorted(p for p in set(listed) & set(upstream) if upstream[p] != listed[p] and (CORPUS / p).is_file()):
        try:
            diff = _file_drift(path, CORPUS / path, _get_text(raw_url(path, ref)))
        except _FETCH_ERRORS as exc:
            print(f"Could not fetch upstream {path}: {exc}", file=sys.stderr)
            failed = True
            continue
        if diff:
            drifted.append(path)
            print(f"Upstream {path} drifted from {(CORPUS / path).relative_to(ROOT)}:")
            print("\n".join(diff))
    return drifted, failed


def main(*, ref: str | None = None) -> int:
    """Compare with upstream ``ref``, or with the newest release tag (itself compared with the pinned tag)."""
    findings: list[str] = []
    if ref is None:
        resolved = _release_ref()
        if resolved is None:
            return EXIT_FETCH
        ref, findings = resolved
    else:
        print(f"Upstream {REPO}@{_upstream_sha(ref)} ({ref})")
    try:
        upstream = upstream_blobs(ref)
    except _FETCH_ERRORS as exc:
        print(f"Could not list upstream {ref}: {exc}", file=sys.stderr)
        return EXIT_FETCH
    listed = _listed()
    findings += [*(f"Upstream added {p}" for p in sorted(set(upstream) - set(listed))),
                *(f"Upstream removed {p}" for p in sorted(set(listed) - set(upstream))),
                *(f"Vendored {p} is missing from the corpus" for p in sorted(listed) if not (CORPUS / p).is_file())]
    for finding in findings:
        print(finding)
    drifted, failed = _content_drift(listed=listed, upstream=upstream, ref=ref)
    findings += drifted
    if failed:
        return EXIT_FETCH
    if findings:
        return EXIT_DRIFT
    print("The corpus matches upstream's managed files.")
    return EXIT_SAME


_SCRIPT_BLOCK = re.compile(r"^# /// script\s*$\n(?P<body>(?:^#(?: .*)?$\n)+?)^# ///\s*$", re.MULTILINE)


def script_dependencies(script: Path) -> list[str]:
    """The ``dependencies`` of a script's inline (PEP 723) metadata block."""
    match = _SCRIPT_BLOCK.search(script.read_text(encoding="utf-8"))
    if match is None:
        raise ValueError(f"{script} has no inline script metadata")
    body = "\n".join(line[2:] if line.startswith("# ") else line[1:] for line in match["body"].splitlines())
    return list(tomllib.loads(body).get("dependencies", []))


def harvest_command(checkout: Path, *, uv: str) -> list[str]:
    """``uv run`` of upstream's validator tests under pytest with the harvest plugin and validate.py's dependencies."""
    deps = ["pytest", *script_dependencies(checkout / "validation" / "validate.py")]
    return [uv, "run", "--no-project", *(arg for dep in deps for arg in ("--with", dep)), "python", "-m", "pytest",
            "-p", HARVEST_PLUGIN, "-p", "no:cacheprovider", "--import-mode=importlib", "-q",
            "--rootdir", str(checkout), *(str(checkout / test) for test in HARVEST_TESTS)]


def harvest(*, checkout: Path, out: Path) -> int:
    """Harvest upstream's accepted validator test documents from ``checkout`` into ``out``."""
    uv = shutil.which("uv")
    if uv is None:
        print("The harvest runs upstream's tests through `uv run`, and uv is not on PATH.", file=sys.stderr)
        return EXIT_HARVEST
    with tempfile.TemporaryDirectory() as tmp:
        staged = Path(tmp) / "harvested"
        env = {**os.environ, "OSSIE_HARVEST_OUT": str(staged),
               "OSSIE_HARVEST_VALIDATE": str(checkout / "validation" / "validate.py"),
               "PYTHONPATH": os.pathsep.join([str(Path(__file__).resolve().parent), str(checkout / "validation")]),
               "PYTHONDONTWRITEBYTECODE": "1"}
        run = subprocess.run(harvest_command(checkout, uv=uv), cwd=checkout, env=env, capture_output=True, text=True,
                             check=False, timeout=HARVEST_TIMEOUT)
        print(run.stdout[-4000:])
        if run.returncode != 0:
            print(f"Upstream's validator tests did not pass (pytest exit {run.returncode}):\n{run.stderr[-4000:]}",
                  file=sys.stderr)
            return EXIT_HARVEST
        texts = {path.name: path.read_text(encoding="utf-8") for path in sorted(staged.glob(_YAML_FILES))}
        cases = {path.name: path.read_text(encoding="utf-8")
                 for path in sorted((staged / HARVESTED_ONTOLOGY).glob(_YAML_FILES))}
    if not texts:
        print("The harvest captured no accepted document.", file=sys.stderr)
        return EXIT_HARVEST
    for directory, documents in ((out, texts), (out / HARVESTED_ONTOLOGY, cases)):
        if documents:
            directory.mkdir(parents=True, exist_ok=True)
        for stale in directory.glob(_YAML_FILES):
            stale.unlink()
        for name, text in documents.items():
            (directory / name).write_text(text, encoding="utf-8")
    print(f"Harvested {len(texts)} document(s) and {len(cases)} ontology case(s) into {out}.")
    return EXIT_SAME


class VendorRefused(Exception):
    """A re-vendor input that would read or write outside its roots."""


class RollbackFailed(Exception):
    """A failed swap that could not restore every path it touched."""


def blob_sha(data: bytes) -> str:
    """The git blob sha of ``data``."""
    return hashlib.sha1(b"blob %d\0" % len(data) + data, usedforsecurity=False).hexdigest()


def _git(checkout: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=checkout, check=True, capture_output=True, text=True).stdout


def _is_managed(path: str) -> bool:
    return path in MANAGED_FILES or path.startswith(MANAGED_DIRS)


def _inside(root: Path, relative: str) -> Path:
    """``root / relative``, refused when it is absolute or resolves outside ``root``."""
    if PurePosixPath(relative).is_absolute() or ".." in PurePosixPath(relative).parts:
        raise VendorRefused(f"{relative!r} escapes {root}")
    target = root / relative
    if not target.resolve().is_relative_to(root.resolve()):
        raise VendorRefused(f"{relative!r} resolves outside {root}")
    return target


def _head_blobs(checkout: Path) -> dict[str, str]:
    """Each managed path at the checkout's HEAD and its blob sha; refused when one is not a regular file."""
    out: dict[str, str] = {}
    for entry in filter(None, _git(checkout, "ls-tree", "-r", "-z", "HEAD").split("\0")):
        meta, path = entry.split("\t", 1)
        mode, _, sha = meta.split()
        if _is_managed(path):
            if mode not in ("100644", "100755"):
                raise VendorRefused(f"{path!r} is not a regular file at HEAD")
            out[path] = sha
    return out


def _blob_bytes(checkout: Path, shas: list[str]) -> list[bytes]:
    data = subprocess.run(["git", "cat-file", "--batch"], cwd=checkout, input="".join(f"{s}\n" for s in shas).encode(),
                          check=True, capture_output=True).stdout
    out, pos = [], 0
    for _ in shas:
        header_end = data.index(b"\n", pos)
        start = header_end + 1
        end = start + int(data[pos:header_end].split()[2])
        out.append(data[start:end])
        pos = end + 1
    return out


def _managed_snapshot(checkout: Path) -> dict[str, bytes]:
    """Every managed file at the checkout's HEAD, read from its blobs; refused when the work tree differs from HEAD."""
    blobs = _head_blobs(checkout)
    missing = sorted(set(MANAGED_FILES) - set(blobs))
    if missing:
        raise VendorRefused(f"the checkout lacks managed file(s): {', '.join(missing)}")
    dirty = [line[3:] for line in _git(checkout, "status", "--porcelain", "--untracked-files=no", "--",
                                       *MANAGED_FILES, *MANAGED_DIRS).splitlines()]
    if dirty:
        raise VendorRefused(f"managed file(s) differ from HEAD: {', '.join(dirty)}")
    paths = sorted(blobs)
    return dict(zip(paths, _blob_bytes(checkout, [blobs[p] for p in paths]), strict=True))


def _previous_listing(out: Path) -> list[str]:
    provenance = out / PROVENANCE.name
    if not provenance.is_file():
        return []
    listed = list((yaml.safe_load(provenance.read_text(encoding="utf-8")) or {}).get("files") or {})
    for path in listed:
        _inside(out, path)
    return listed


def _provenance_text(*, commit: str, committed: str, tag: str | None, shas: dict[str, str]) -> str:
    body: dict[str, Any] = {"repository": REPO, "commit": commit, "committed": committed}
    if tag is not None:
        body["tag"] = tag
    body |= {"harvested": f"{HARVESTED.name}/", "files": dict(sorted(shas.items(), key=lambda kv: kv[0].lower()))}
    return PROVENANCE_HEADER + yaml.safe_dump(body, sort_keys=False, width=1000)


def _package_writes(*, out: Path, files: dict[str, bytes]) -> dict[str, bytes]:
    """The packaged schema copies ``files`` refreshes; none unless ``out`` is the default corpus."""
    if out != CORPUS.resolve():
        return {}
    return {name: files[upstream] for name, upstream in PACKAGED_COPIES.items() if upstream in files}


def _swap_in(*, writes: dict[tuple[Path, str], bytes], deletes: list[tuple[Path, str]]) -> None:
    """Delete ``deletes`` and write ``writes`` (in order), each a (root, relative path) pair; any failure restores every
    touched path. The touched files are first saved to a temp directory, kept only when the restore fails."""
    touched = [*deletes, *writes]
    backup = {key: (key[0] / key[1]).read_bytes() for key in touched if (key[0] / key[1]).is_file()}
    saved = _save_backups(backup)
    try:
        for root, path in deletes:
            target = root / path
            target.unlink(missing_ok=True)
            _prune_empty_parents(target, root=root)
        for (root, path), data in writes.items():
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_bytes(data)
    except OSError as exc:
        unrestored = _restore(touched=touched, backup=backup)
        if unrestored:
            raise RollbackFailed(f"{exc}; not restored: {', '.join(unrestored)}; their previous bytes are saved "
                                 f"under {saved}") from exc
        _discard(saved)
        raise
    _discard(saved)


def _restore(*, touched: list[tuple[Path, str]], backup: dict[tuple[Path, str], bytes]) -> list[str]:
    """Put every touched path back as ``backup`` holds it; the paths that could not be."""
    failed = []
    for key in touched:
        root, path = key
        try:
            if key in backup:
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                (root / path).write_bytes(backup[key])
            else:
                (root / path).unlink(missing_ok=True)
                _prune_empty_parents(root / path, root=root)
        except OSError:
            failed.append(str(root / path))
    return failed


def _save_backups(backup: dict[tuple[Path, str], bytes]) -> Path:
    """``backup`` written to a fresh temp directory; refused when that fails, the partial directory removed (or named,
    when it cannot be)."""
    saved: Path | None = None
    try:
        saved = Path(tempfile.mkdtemp(prefix="ossie-vendor-backup-"))
        roots = list(dict.fromkeys(key[0] for key in backup))
        for (root, path), data in backup.items():
            # The corpus keeps its layout; any other root goes under a subdirectory named for it.
            target = saved / path if root == roots[0] else saved / root.name / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
    except OSError as exc:
        if saved is not None:
            _discard(saved)
        raise VendorRefused(f"could not back up the corpus before changing it: {exc}") from exc
    return saved


def _discard(saved: Path) -> None:
    try:
        shutil.rmtree(saved)
    except OSError as exc:
        print(f"Could not remove the corpus backup {saved}: {exc}", file=sys.stderr)


def _prune_empty_parents(target: Path, *, root: Path) -> None:
    for parent in target.parents:
        if parent == root or not parent.is_dir() or any(parent.iterdir()):
            return
        parent.rmdir()


def _harvested_files(directory: Path) -> list[Path]:
    """The harvested documents and ontology cases under ``directory``."""
    return [*directory.glob(_YAML_FILES), *(directory / HARVESTED_ONTOLOGY).glob(_YAML_FILES)]


def vendor(*, checkout: Path, out: Path) -> int:
    """Re-vendor the managed files of ``checkout`` into ``out``; ``out`` is untouched unless every step succeeds."""
    try:
        files = _managed_snapshot(checkout)
        removed = [path for path in _previous_listing(out) if path not in files]
        commit = _git(checkout, "rev-parse", "HEAD").strip()
        committed = _git(checkout, "log", "-1", "--format=%cI", "HEAD").strip()[:10]
        tagged = newest_release({t: commit for t in _git(checkout, "tag", "--points-at", "HEAD").split()
                                 if RELEASE_TAG.fullmatch(t)})
        for path in [*files, PROVENANCE.name, HARVESTED.name]:
            _inside(out, path)
    except (VendorRefused, OSError, subprocess.CalledProcessError) as exc:
        print(f"Re-vendor refused: {exc}", file=sys.stderr)
        return EXIT_VENDOR
    with tempfile.TemporaryDirectory() as tmp:
        staged_harvest = Path(tmp) / HARVESTED.name
        code = harvest(checkout=checkout, out=staged_harvest)
        if code != EXIT_SAME:
            return code
        documents = {f"{HARVESTED.name}/{d.relative_to(staged_harvest).as_posix()}": d.read_bytes()
                     for d in sorted(_harvested_files(staged_harvest))}
    stale = [f"{HARVESTED.name}/{d.relative_to(out / HARVESTED.name).as_posix()}"
             for d in _harvested_files(out / HARVESTED.name)]
    shas = {path: blob_sha(data) for path, data in files.items()}
    corpus_writes = {**files, **documents,
                     PROVENANCE.name: _provenance_text(commit=commit, committed=committed, tag=tagged[0] if tagged else None, shas=shas).encode("utf-8")}
    deletes = [p for p in [*removed, *stale] if p not in corpus_writes]
    code = _write(out=out, corpus_writes=corpus_writes, package_writes=_package_writes(out=out, files=files),
                  deletes=deletes)
    if code == EXIT_SAME:
        print(f"Vendored {len(files)} file(s) from {REPO}@{commit} into {out}.")
    return code


def _write(*, out: Path, corpus_writes: dict[str, bytes], package_writes: dict[str, bytes],
           deletes: list[str]) -> int:
    packaged = PACKAGED_SCHEMAS.resolve()
    corpus_deletes = [(out, p) for p in deletes]
    try:
        for root, path in [*((out, p) for p in corpus_writes), *corpus_deletes,
                           *((packaged, p) for p in package_writes)]:
            _inside(root, path)
        _swap_in(writes={**{(out, p): d for p, d in corpus_writes.items()},
                         **{(packaged, p): d for p, d in package_writes.items()}}, deletes=corpus_deletes)
    except VendorRefused as exc:
        print(f"Re-vendor refused: {exc}", file=sys.stderr)
        return EXIT_VENDOR
    except RollbackFailed as exc:
        print(f"Re-vendor failed and was NOT fully rolled back: {exc}", file=sys.stderr)
        return EXIT_VENDOR
    except OSError as exc:
        print(f"Re-vendor failed and was rolled back: {exc}", file=sys.stderr)
        return EXIT_VENDOR
    return EXIT_SAME


def cli(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--harvest", type=Path, metavar="CHECKOUT", help="an apache/ossie checkout to harvest")
    mode.add_argument("--vendor", type=Path, metavar="CHECKOUT", help="an apache/ossie checkout to re-vendor from")
    parser.add_argument("--out", type=Path, help="where harvested documents (default: the corpus harvested/) or the "
                                                  "vendored corpus (default: the corpus) go")
    mode.add_argument("--newest-release", action="store_true", help="print upstream's newest release tag and commit")
    parser.add_argument("--ref", help="the drift check's upstream revision (default: the newest release tag)")
    args = parser.parse_args(argv)
    if args.ref is not None and (args.harvest is not None or args.vendor is not None or args.newest_release):
        parser.error("--ref names the drift check's revision")
    if args.newest_release:
        newest = _resolve_newest()
        if newest is None:
            return EXIT_FETCH
        print(*newest)
        return EXIT_SAME
    if args.harvest is not None:
        return harvest(checkout=args.harvest.resolve(), out=(args.out or HARVESTED).resolve())
    if args.vendor is not None:
        return vendor(checkout=args.vendor.resolve(), out=(args.out or CORPUS).resolve())
    return main(ref=args.ref)


if __name__ == "__main__":
    sys.exit(cli(sys.argv[1:]))
