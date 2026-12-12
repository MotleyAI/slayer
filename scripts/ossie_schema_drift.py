"""Compare the vendored Ossie corpus with upstream main, and harvest upstream's validator test documents.

Run weekly by `.github/workflows/ossie-schema-drift.yml`; the file list comes from the corpus provenance file.
Exit 0 = all identical, 1 = any file drifted (diffs printed), 2 = any upstream fetch failed.

`--harvest <checkout> [--out DIR]` runs upstream `validation/test_validate.py` and `validation/tests/` through
`uv run` with `ossie_harvest_plugin.py`, writing every semantic-model document they pass to `validate_document` and
upstream accepts to DIR (default: the corpus `harvested/`), and every ontology and mapping case they validate to
DIR/ontology/. Exit 0 = harvested, 3 = the harvest failed.

`--vendor <checkout> [--out DIR]` re-vendors the corpus (default DIR: the corpus) from an apache/ossie checkout: copies
every managed file byte for byte, harvests, then swaps the snapshot in and writes the provenance last; a vendor into the
default corpus also writes the schema copies the package ships. Exit 0 = vendored, 3 = the harvest failed, 4 = refused
(a path escaping the checkout, the corpus or the package schemas, a missing or uncommitted managed file) or a write
failed (rolled back). `--only PATH...` re-vendors only those managed paths, without a harvest, recording their upstream
commit under the provenance's `scoped`.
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
COMMITS_URL = f"https://api.github.com/repos/{REPO}/commits?per_page=1"
TIMEOUT = 60.0
HARVEST_TIMEOUT = 1800
_YAML_FILES = "*.yaml"

EXIT_SAME, EXIT_DRIFT, EXIT_FETCH, EXIT_HARVEST, EXIT_VENDOR = 0, 1, 2, 3, 4

# The managed file set: these files, plus every tracked file under these directories.
MANAGED_FILES = (
    "LICENSE", "NOTICE", SCHEMA_PATH, "core-spec/spec.md", "core-spec/spec.yaml", "core-spec/expression_language.md",
    "core-spec/relational_semantics.md", "core-spec/wide_table_semantics.md", "core-spec/spec_layers.md",
    "compliance/expressions/valid.txt", "compliance/expressions/invalid.txt", "validation/validate.py",
    "python/src/ossie/_loading.py", "ontology/ontology.json", "ontology/mapping.json", "ontology/ontology.md",
)
MANAGED_DIRS = ("examples/", "compliance/portability/", "compliance/wide_table/", "compliance/query/")
PROVENANCE_HEADER = (
    "# Provenance of the vendored apache/ossie corpus (byte-identical copies at upstream paths, relative to this"
    " directory).\n# Each file maps to its upstream git blob sha; harvested/ holds documents harvested from upstream"
    " validation/tests.\n# Written by `python scripts/ossie_schema_drift.py --vendor <checkout>`.\n"
)


def raw_url(path: str) -> str:
    """The raw URL of ``path`` on upstream main."""
    return f"https://raw.githubusercontent.com/{REPO}/main/{path}"


def vendored_files() -> list[tuple[str, Path]]:
    """(upstream path, vendored path) for every file the provenance lists; the corpus keeps upstream's layout."""
    provenance = yaml.safe_load(PROVENANCE.read_text(encoding="utf-8"))
    return [(upstream, CORPUS / upstream) for upstream in provenance["files"]]


def canonical(schema: Any) -> list[str]:
    """Key-sorted, indented JSON lines, so formatting never reads as drift."""
    return json.dumps(schema, sort_keys=True, indent=2).splitlines()


def drift(*, vendored: Any, upstream: Any) -> list[str]:
    """Unified diff of the canonical forms; empty when the schemas agree."""
    return _diff(canonical(vendored), canonical(upstream))


def _diff(vendored: list[str], upstream: list[str]) -> list[str]:
    return list(difflib.unified_diff(vendored, upstream, fromfile="vendored", tofile="upstream", lineterm=""))


def _get_text(url: str) -> str:
    with urllib.request.urlopen(url, timeout=TIMEOUT) as response:  # noqa: S310 — fixed https URLs
        return response.read().decode("utf-8")


# OSError: URL, timeout and connection errors; ValueError: bad JSON or UTF-8; HTTPException: a truncated body.
_FETCH_ERRORS = (OSError, ValueError, http.client.HTTPException)


def _upstream_sha() -> str:
    """The last upstream commit, or ``unknown``; informational only."""
    try:
        commits = json.loads(_get_text(COMMITS_URL))
    except _FETCH_ERRORS:
        return "unknown"
    return commits[0]["sha"] if commits else "unknown"


def _file_drift(upstream_path: str, local: Path, upstream_text: str) -> list[str]:
    vendored_text = local.read_bytes().decode("utf-8")
    if upstream_path == SCHEMA_PATH:
        return drift(vendored=json.loads(vendored_text), upstream=json.loads(upstream_text))
    if vendored_text == upstream_text:
        return []
    return _diff(vendored_text.splitlines(), upstream_text.splitlines()) or ["Line endings differ."]


def main() -> int:
    print(f"Upstream {REPO}@{_upstream_sha()}")
    failed, drifted = False, False
    for upstream_path, local in vendored_files():
        try:
            diff = _file_drift(upstream_path, local, _get_text(raw_url(upstream_path)))
        except _FETCH_ERRORS as exc:
            print(f"Could not fetch upstream {upstream_path}: {exc}", file=sys.stderr)
            failed = True
            continue
        if diff:
            drifted = True
            print(f"Upstream {upstream_path} drifted from {local.relative_to(ROOT)}:")
            print("\n".join(diff))
    if failed:
        return EXIT_FETCH
    if drifted:
        return EXIT_DRIFT
    print("Every vendored file matches upstream.")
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


def _previous_provenance(out: Path) -> dict[str, Any]:
    provenance = out / PROVENANCE.name
    if not provenance.is_file():
        return {}
    return yaml.safe_load(provenance.read_text(encoding="utf-8")) or {}


def _provenance_text(*, commit: str, committed: str, shas: dict[str, str],
                     scoped: list[dict[str, Any]] | None = None) -> str:
    body: dict[str, Any] = {"repository": REPO, "commit": commit, "committed": committed,
                            "harvested": f"{HARVESTED.name}/"}
    if scoped:
        body["scoped"] = scoped
    body["files"] = dict(sorted(shas.items(), key=lambda kv: kv[0].lower()))
    return PROVENANCE_HEADER + yaml.safe_dump(body, sort_keys=False, width=1000)


def _in_scope(path: str, only: tuple[str, ...]) -> bool:
    return any(path == p or (p.endswith("/") and path.startswith(p)) for p in only)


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
                     PROVENANCE.name: _provenance_text(commit=commit, committed=committed, shas=shas).encode("utf-8")}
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


def vendor_scoped(*, checkout: Path, out: Path, only: tuple[str, ...]) -> int:
    """Re-vendor only the managed paths ``only`` (a file, or a directory ending in ``/``), without a harvest; the
    provenance keeps its base commit and records the checkout's commit for these paths under ``scoped``."""
    try:
        outside = [p for p in only if not _is_managed(p) or ".." in PurePosixPath(p).parts]
        if outside:
            raise VendorRefused(f"not managed path(s): {', '.join(outside)}")
        files = {p: d for p, d in _managed_snapshot(checkout).items() if _in_scope(p, only)}
        previous = _previous_provenance(out)
        listed: dict[str, str] = previous.get("files") or {}
        for path in [*listed, *files, PROVENANCE.name]:
            _inside(out, path)
        commit = _git(checkout, "rev-parse", "HEAD").strip()
        committed = _git(checkout, "log", "-1", "--format=%cI", "HEAD").strip()[:10]
    except (VendorRefused, OSError, subprocess.CalledProcessError) as exc:
        print(f"Re-vendor refused: {exc}", file=sys.stderr)
        return EXIT_VENDOR
    shas = {**{p: s for p, s in listed.items() if not _in_scope(p, only)},
            **{p: blob_sha(d) for p, d in files.items()}}
    scoped = [s for s in previous.get("scoped") or [] if not all(_in_scope(p, only) for p in s["paths"])]
    scoped.append({"commit": commit, "committed": committed, "paths": list(only)})
    text = _provenance_text(commit=str(previous.get("commit", "")), committed=str(previous.get("committed", "")),
                            shas=shas, scoped=scoped)
    deletes = [p for p in listed if _in_scope(p, only) and p not in files]
    code = _write(out=out, corpus_writes={**files, PROVENANCE.name: text.encode("utf-8")},
                  package_writes=_package_writes(out=out, files=files), deletes=deletes)
    if code == EXIT_SAME:
        print(f"Vendored {len(files)} file(s) under {', '.join(only)} from {REPO}@{commit} into {out}.")
    return code


def cli(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--harvest", type=Path, metavar="CHECKOUT", help="an apache/ossie checkout to harvest")
    mode.add_argument("--vendor", type=Path, metavar="CHECKOUT", help="an apache/ossie checkout to re-vendor from")
    parser.add_argument("--out", type=Path, help="where harvested documents (default: the corpus harvested/) or the "
                                                  "vendored corpus (default: the corpus) go")
    parser.add_argument("--only", nargs="+", metavar="PATH",
                        help="with --vendor: re-vendor only these managed files or directories (ending in /)")
    args = parser.parse_args(argv)
    if args.only and args.vendor is None:
        parser.error("--only needs --vendor")
    if args.harvest is not None:
        return harvest(checkout=args.harvest.resolve(), out=(args.out or HARVESTED).resolve())
    if args.vendor is not None:
        out = (args.out or CORPUS).resolve()
        if args.only:
            return vendor_scoped(checkout=args.vendor.resolve(), out=out, only=tuple(args.only))
        return vendor(checkout=args.vendor.resolve(), out=out)
    return main()


if __name__ == "__main__":
    sys.exit(cli(sys.argv[1:]))
