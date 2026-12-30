"""YAML-based storage for datasets and datasources.

v4: datasets live under ``<base_dir>/models/<data_source>/<name>.yaml``
so two datasources sharing a table name don't collide. The datasource priority
list — used to disambiguate bare-name lookups — is stored at
``<base_dir>/priority.yaml``.

On open, ``migrate_yaml_layout`` walks the legacy flat layout and moves each
file into the new subdirectory. See ``slayer/storage/v4_migration.py`` for the
contract details.

Embedding rows now live in a SQLite sidecar at
``<base_dir>/embeddings.db`` (via :class:`SidecarEmbeddingStore`) instead of
a single ``embeddings.yaml`` whose whole-file-rewrite-on-save bottlenecked
``slayer ingest``. Any legacy ``embeddings.yaml`` is silently renamed
to ``embeddings.yaml.legacy`` on first open; re-run ``slayer ingest`` (or
rely on ``--ingest-on-startup``) to repopulate ``embeddings.db``. Memory ids
are now derived from ``memories.yaml`` itself (``last_row.id + 1``), so the
companion ``counters.yaml`` file is no longer used; it is similarly renamed
to ``counters.yaml.legacy`` if present. Both renames are idempotent: if a
``.legacy`` file already exists at upgrade time, both files are left alone.
"""

import asyncio
import contextlib
import os
import time
from typing import Any
from collections.abc import Callable, Generator, Hashable, Sequence

import yaml
from pydantic import ValidationError

try:  # POSIX-only; Windows users get the no-op fallback.
    import fcntl as _fcntl
except ImportError:  # pragma: no cover — Windows
    _fcntl = None  # type: ignore[assignment]

from slayer.core.deprecation import outside_stacklevel, warn_deprecated
from slayer.core.document_text import parse_document_text
from slayer.core.errors import (
    IdCollisionError,
    ReadOnlyOpenError,
    StoredDocumentLoadError,
    UnreadableDocumentError,
    upgrade_needed,
)
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.memories.models import Memory, _validate_memory_id_charset
from slayer.storage.atomic_write import _atomic_write_text, _atomic_write_yaml, _fsync_dir
from slayer.storage.base import (
    DATASOURCE_NAME,
    StorageBackend,
    _validate_path_component,
    _write_dataset_sample,
    without_none,
)
from slayer.storage import content_fingerprint
from slayer.storage.folder_documents import FileVersion, FolderDocuments, Snapshot
from slayer.storage.stored_layout import JOURNAL, Folder, FolderWrite, applied, journal_text, pending_journal
from slayer.storage.content_fingerprint import StatKey, stat_key, tree_fingerprint
from slayer.storage.document_loading import Loaded, stored_document_boundary
from slayer.storage.sidecar_embedding_store import (
    NoEmbeddingStore,
    SidecarEmbeddingsMixin,
    SidecarEmbeddingStore,
)
from slayer.storage.migrations import stamp_stored
from slayer.storage.ontology_documents import MAPPING_NAME, ONTOLOGY_NAME
from slayer.storage.v4_migration import flat_dataset_files, migrate_yaml_layout


_LEGACY_RENAMES = ("embeddings.yaml", "counters.yaml")
_LEGACY_MEMORIES = "memories.yaml"
_PRE_2_0_OPEN = ("moving a pre-2.0 store on open is deprecated and removed in SLayer 3.0: "
                 "upgrade older stores with `slayer storage upgrade`")
_YAML_EXTS = (".yaml", ".yml")  # NOSONAR(S1192) — full filenames in _LEGACY_RENAMES are semantically distinct from this extension tuple

_MD_FENCE = "---\n"


# ---- memory <-> .md --------------------------------------------


def _memory_dict_to_md(data: dict[str, Any]) -> str:
    """A stored memory dict as ``.md`` text: ``id`` is the file name, ``learning`` the body."""
    front = {k: v for k, v in data.items() if k not in ("id", "learning")}
    fm = yaml.safe_dump(without_none(front), sort_keys=True, default_flow_style=False, allow_unicode=True)
    return f"{_MD_FENCE}{fm}{_MD_FENCE}{data.get('learning', '')}"


def _memory_to_md(memory: Memory) -> str:
    """Serialise a :class:`Memory` to ``---\\n{frontmatter}---\\n{learning}``.

    ``id`` and ``learning`` are excluded from the frontmatter (``id`` is the
    filename; ``learning`` is the body). None/empty ``description`` /
    ``entities`` / ``query`` are omitted. The learning body is written
    verbatim — no appended/normalized trailing newline — so a read → write
    round-trip is byte-stable (seed skip-if-unchanged depends on this).
    """
    data = memory.model_dump(mode="json")
    learning = data.pop("learning")
    data.pop("id", None)
    if not data.get("description"):
        data.pop("description", None)
    if not data.get("entities"):
        data.pop("entities", None)
    fm = yaml.safe_dump(
        without_none(data), sort_keys=True, default_flow_style=False, allow_unicode=True,
    )
    return f"{_MD_FENCE}{fm}{_MD_FENCE}{learning}"


def _decoded_text(raw: bytes) -> str:
    """A memory file's bytes as UTF-8 text with universal newlines, as a text-mode read gives it."""
    return raw.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")


def _md_to_memory_dict(memory_id: str, text: str) -> dict[str, Any]:
    """Inverse of :func:`_memory_to_md`, as the raw stored dict. Splits only the FIRST frontmatter
    block, so a learning body that itself contains a ``---`` line survives.
    ``id`` is injected from the filename (single source of truth)."""
    if text.startswith(_MD_FENCE):
        head, sep, body = text.partition("\n" + _MD_FENCE)
        if sep:
            fm = parse_document_text(head[len(_MD_FENCE):])
            data = dict(fm) if isinstance(fm, dict) else {}
            data["id"] = memory_id
            data["learning"] = body
            return data
    # No frontmatter fence: whole text is the learning body.
    return {"id": memory_id, "learning": text}


def _cache_admit(path: str, key_before: StatKey) -> StatKey | None:
    """Stable-read admission: return the post-read stat key iff the file was
    unchanged during the read, else ``None`` (a mid-read external edit — or a
    legacy migration write-back, which rewrites the file — must not pin the
    just-parsed object under a key that no longer matches its bytes). A file
    removed mid-read (OSError) also yields ``None``."""
    try:
        key_after = stat_key(path)
    except OSError:
        return None
    return key_after if key_after == key_before else None


def _entry_problem(*, path: str, real_root: str) -> str | None:
    """Why a folder entry is not a document file: a link leading out of the folder, or not a regular file."""
    if os.path.islink(path) and os.path.dirname(os.path.realpath(path)) != real_root:
        return "is a link leading out of the folder"
    if not os.path.isfile(path):
        return "is not a regular file"
    return None


def _entry_text(*, path: str, real_root: str) -> tuple[str, str | None]:
    """A folder entry's text, else why it is not a readable document file."""
    problem = _entry_problem(path=path, real_root=real_root)
    if problem is not None:
        return "", problem
    try:
        with open(path, encoding="utf-8", newline="") as f:  # NOSONAR(S7493) — local read
            return f.read(), None
    except UnicodeDecodeError as exc:
        return "", f"is not UTF-8 text: {exc}"
    except OSError as exc:
        return "", f"cannot be read: {exc}"


#: How many times a read retries a folder whose membership changes while it is read.
_SNAPSHOT_TRIES = 8
#: How many times a file changing while read is read again.
_READ_TRIES = 8


def _document_entries(root: str) -> list[str]:
    """A datasource folder's document entries: no hidden file, no lock."""
    return sorted(e for e in os.listdir(root)  # NOSONAR(S6549) — root from a validated datasource name
                  if not e.startswith(".") and not e.endswith(".lock"))


@contextlib.contextmanager
def _dir_lock(root: str) -> Generator[None, None, None]:
    """An exclusive ``flock`` on ``root``'s lock file, which is never removed, so a waiter and a new locker always
    share one inode; a no-op without ``fcntl``."""
    if _fcntl is None:
        yield
        return
    with open(os.path.join(root, ".write.lock"), "ab") as fh:
        _fcntl.flock(fh.fileno(), _fcntl.LOCK_EX)
        try:
            yield
        finally:
            _fcntl.flock(fh.fileno(), _fcntl.LOCK_UN)


def _current_version(path: str, *, held: FileVersion | None) -> FileVersion | None:
    """``held`` while the file's stat proves it unchanged since (and not racily so), else ``None``."""
    if held is None:
        return None
    try:
        stamp = stat_key(path)
    except OSError:
        return None
    return held if stamp == held.stamp and stamp[3] < held.read_at_ns - content_fingerprint.RACY_NS else None


def _entry_version(path: str, *, real_root: str, held: FileVersion | None) -> tuple[FileVersion | None, str]:
    """A folder entry's current version (``held`` while unchanged), else why it is not a readable document file."""
    problem = _entry_problem(path=path, real_root=real_root)
    if problem is not None:
        return None, problem
    version = _current_version(path, held=held)
    if version is not None:
        return version, ""
    _, problem, version = _stable_read(path, real_root=real_root)
    return version, problem or "cannot be read"


def _stable_read(path: str, *, real_root: str) -> tuple[str, str | None, FileVersion | None]:
    """A folder entry read while its stat stays the same: its text, why it cannot be read, and its version."""
    for _ in range(_READ_TRIES):
        read_at = time.time_ns()
        try:
            before = stat_key(path)
        except OSError as exc:
            return "", f"cannot be read: {exc}", None
        text, problem = _entry_text(path=path, real_root=real_root)
        if problem is not None:
            return text, problem, None
        try:
            after = stat_key(path)
        except OSError:
            continue
        if after == before:
            return text, None, FileVersion(text=text, stamp=after, read_at_ns=read_at)
    return "", "kept changing while read", None


def _exact_entry_exists(dir_path: str, entry_name: str) -> bool:
    """True iff ``dir_path`` contains an entry named exactly
    ``entry_name`` — unlike ``os.path.exists``, which matches any case
    variant on a case-insensitive filesystem."""
    try:
        return entry_name in os.listdir(dir_path)  # NOSONAR(S6549) — callers pass store dirs built from validated components
    except (FileNotFoundError, NotADirectoryError):
        return False


def _normalize_legacy_memory_rows(
    rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Legacy dedupe (int/str id duplicates); fails loud on
    divergent content. Used by the one-time ``memories.yaml`` migration."""
    seen: dict[str, dict[str, Any]] = {}
    for row in rows:
        raw = row.get("id")
        if isinstance(raw, bool):
            continue
        if isinstance(raw, int):
            key = str(raw)
        elif isinstance(raw, str):
            key = raw
        else:
            continue
        if key not in seen:
            seen[key] = row
            continue
        prior = seen[key]
        if YAMLStorage._rows_content_equal(prior, row):
            if isinstance(prior.get("id"), int):
                continue
            seen[key] = row
            continue
        raise ValueError(
            f"Cannot migrate Memory rows: id {key!r} exists in both int and "
            f"str forms with different content "
            f"(learning={prior.get('learning')!r} vs "
            f"{row.get('learning')!r}). Resolve manually."
        )
    return list(seen.values())


def _legacy_memory_rows(legacy: str) -> list[Any]:
    """The rows of legacy file ``legacy``; raises on a non-list root, a non-dict row or an id that cannot migrate
    (normalising would drop the row, and the file would then be deleted)."""
    with open(legacy, encoding="utf-8") as f:  # NOSONAR(S7493) — sync I/O in async by design
        raw = parse_document_text(f.read())  # UnreadableDocumentError propagates → fail loud
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError(
            f"{legacy}: expected a top-level YAML list of memory rows, got "
            f"{type(raw).__name__}. Refusing to migrate."
        )
    for r in raw:
        if not isinstance(r, dict):
            raise ValueError(
                f"{legacy}: every memory row must be a mapping; got "
                f"{type(r).__name__}. Refusing to migrate."
            )
        rid = r.get("id")
        if isinstance(rid, bool) or not isinstance(rid, (int, str)) or rid == "":
            raise ValueError(
                f"{legacy}: memory row has a missing or invalid id ({rid!r}). "
                f"Refusing to migrate; fix the row by hand."
            )
    return raw


def _claim_memory_ids(id_by_key: dict[str, str], ids: list[str], *, where: str, hint: str) -> None:
    """Record ``ids`` in ``id_by_key`` (case-folded); raises on two that differ only by case."""
    for rid in ids:
        prior = id_by_key.get(rid.casefold())
        if prior is not None and prior != rid:
            raise ValueError(f"{where}: memory ids {prior!r} and {rid!r} differ only by case{hint}")
        id_by_key[rid.casefold()] = rid


def migrate_memories_layout(base_dir: str) -> None:
    """One-time migration of a legacy flat ``memories.yaml`` into
    per-id ``memories/<id>.md`` files, then delete the legacy file.

    Fails loud (raises, legacy file preserved) on invalid YAML, a non-list
    root, or a non-dict row — a corrupt file must never be treated as empty
    and deleted. Crash-safe: every ``.md`` is written before the legacy file
    is removed, so a crash mid-run re-migrates cleanly on the next open.
    """
    legacy = os.path.join(base_dir, _LEGACY_MEMORIES)
    if not os.path.exists(legacy):
        return
    normalized = _normalize_legacy_memory_rows(_legacy_memory_rows(legacy))
    mem_dir = os.path.join(base_dir, "memories")
    # Case-colliding ids would clobber each other as .md files; refuse
    # before writing anything. Existing stems included for crash-resume.
    id_by_key: dict[str, str] = {}
    stems = [f[: -len(".md")] for f in os.listdir(mem_dir) if f.endswith(".md")] if os.path.isdir(mem_dir) else []
    _claim_memory_ids(id_by_key, stems, where=mem_dir, hint=". Rename one, then reopen.")
    _claim_memory_ids(id_by_key, [str(r["id"]) for r in normalized], where=legacy,
                      hint=" and would collide as files. Rename one, then reopen.")
    os.makedirs(mem_dir, exist_ok=True)
    for r in normalized:
        mem = Memory.model_validate(stamp_stored(r))
        _atomic_write_text(
            path=os.path.join(mem_dir, f"{mem.id}.md"),
            text=_memory_to_md(mem),
        )
    # Guard the removal against a concurrent migrator (two workers opening the
    # same fresh base_dir both run this once): the .md writes are atomic and
    # idempotent, so only the double os.remove would crash. FileNotFoundError
    # here means another process already finished the migration.
    try:
        os.remove(legacy)
    except FileNotFoundError:
        pass


def _check_read_only_open(base_dir: str) -> None:
    """Refuse a read-only open of a store that is absent or that a writable open would migrate."""
    if not os.path.isdir(base_dir):
        raise ReadOnlyOpenError(store=base_dir, reason="no YAML store exists there")
    if flat_dataset_files(os.path.join(base_dir, "models")):
        raise upgrade_needed(store=base_dir, what="it holds datasets in the pre-v4 flat layout")
    if os.path.exists(os.path.join(base_dir, _LEGACY_MEMORIES)):
        raise upgrade_needed(store=base_dir, what="it holds memories in the legacy memories.yaml file")
    for filename in _LEGACY_RENAMES:
        if os.path.exists(os.path.join(base_dir, filename)) and not os.path.exists(
                os.path.join(base_dir, filename + ".legacy")):
            raise upgrade_needed(store=base_dir, what=f"it holds the legacy {filename} file")


class YAMLStorage(SidecarEmbeddingsMixin, FolderDocuments, StorageBackend):
    _ids_collide_as_filenames = True

    def __init__(self, base_dir: str, *, read_only: bool = False, embeddings: bool = True):
        """``read_only`` opens the store without creating or migrating anything, and refuses every write; without
        ``embeddings`` it keeps none and opens no embedding sidecar."""
        self.base_dir = base_dir
        self.models_dir = os.path.join(base_dir, "models")
        self.datasources_dir = os.path.join(base_dir, "datasources")
        self.semantic_models_dir = os.path.join(base_dir, "semantic_models")
        self.ontologies_dir = os.path.join(base_dir, "ontologies")
        self.ontology_mappings_dir = os.path.join(base_dir, "ontology_mappings")
        self._priority_path = os.path.join(base_dir, "priority.yaml")
        # Memories are one ``.md`` file per id under ``memories/``.
        # ``_memories_path`` still names the legacy flat file (used only by the
        # one-time migration below to find it).
        self._memories_path = os.path.join(base_dir, _LEGACY_MEMORIES)
        self._memories_dir = os.path.join(base_dir, "memories")
        # Lock file is a SIBLING of memories/ (not inside it, or the ``*.md``
        # glob would trip over it). Reentrant within the process.
        self._memories_lock_path = os.path.join(base_dir, "memories.lock")
        self._mem_lock_fh: Any = None
        self._mem_lock_depth = 0
        # Opportunistic per-instance load caches keyed by path ->
        # (stat_key, pristine_object). Best-effort — an external edit is caught
        # by the os.stat check on the next read; a stale entry is never served
        # because it is evicted on every write (and on an external delete), and
        # the miss path verifies the file did not change under it (stable-read).
        self._dataset_cache: dict[str, tuple[StatKey, SlayerDataset]] = {}
        self._datasource_cache: dict[
            str, tuple[StatKey, DatasourceConfig]
        ] = {}
        embeddings_path = os.path.join(base_dir, "embeddings.db")
        if read_only:
            _check_read_only_open(base_dir)
            self._opened_read_only = base_dir
            self._embeddings_store = (SidecarEmbeddingStore(db_path=embeddings_path, read_only=True) if embeddings
                                      else NoEmbeddingStore())
            return
        os.makedirs(self.datasources_dir, exist_ok=True)
        os.makedirs(self._memories_dir, exist_ok=True)
        # Idempotent — moves any pre-v4 flat files into <data_source>/ subdirs.
        flat = bool(flat_dataset_files(self.models_dir))
        migrate_yaml_layout(base_dir)
        if flat:
            warn_deprecated(
                f"YAML store {base_dir!r} held datasets in the pre-v4 flat layout, moved on open; "
                f"{_PRE_2_0_OPEN}", removal="3.0", stacklevel=outside_stacklevel())
        # One-time migration of a legacy flat ``memories.yaml`` into
        # per-id ``.md`` files. Fails loud on a corrupt/non-list legacy file
        # (never deletes it); a crash mid-migration re-runs cleanly.
        split = os.path.exists(self._memories_path)
        migrate_memories_layout(base_dir)
        if split:
            warn_deprecated(
                f"YAML store {base_dir!r} held memories in the legacy memories.yaml file, split on open; "
                f"{_PRE_2_0_OPEN}", removal="3.0", stacklevel=outside_stacklevel())
        # Idempotent — rename legacy sidecar files out of the way.
        # If a ``.legacy`` companion already exists (user upgraded twice or
        # manually restored), leave both files in place so we never clobber
        # an existing backup.
        renamed = []
        for filename in _LEGACY_RENAMES:
            current = os.path.join(base_dir, filename)
            legacy = os.path.join(base_dir, filename + ".legacy")
            if os.path.exists(current) and not os.path.exists(legacy):
                os.rename(current, legacy)
                renamed.append(filename)
        if renamed:
            warn_deprecated(
                f"YAML store {base_dir!r} held {' and '.join(renamed)}, renamed to <file>.legacy on open; "
                f"{_PRE_2_0_OPEN}", removal="3.0", stacklevel=outside_stacklevel())
        self._embeddings_store = (SidecarEmbeddingStore(db_path=embeddings_path) if embeddings
                                  else NoEmbeddingStore())

    # ---- cache keys --------------------------------------------------------

    async def cache_identity(self) -> Hashable:
        return os.path.abspath(self.base_dir)

    async def graph_fingerprint(self) -> str | None:
        """Content digest of every YAML and memory ``.md`` file; ``OSError`` propagates (callers force a rebuild)."""
        return await asyncio.to_thread(tree_fingerprint, self.base_dir, suffixes=(*_YAML_EXTS, ".md"))

    # ---- internal helpers --------------------------------------------------

    def _dataset_path(self, data_source: str, name: str) -> str:
        """A dataset's YAML path; both components are validated where the path is composed."""
        _validate_path_component(data_source, kind=DATASOURCE_NAME)
        _validate_path_component(name, kind="dataset name")
        return os.path.join(self.models_dir, data_source, f"{name}.yaml")

    def _datasource_path(self, name: str) -> str:
        """A datasource's YAML path; ``name`` is validated where the path is composed."""
        _validate_path_component(name, kind=DATASOURCE_NAME)
        return os.path.join(self.datasources_dir, f"{name}.yaml")

    def _dataset_entry_exists(self, *, data_source: str, name: str) -> bool:
        """Exact-case existence check for both path components of a dataset."""
        return _exact_entry_exists(
            dir_path=self.models_dir, entry_name=data_source,
        ) and _exact_entry_exists(
            dir_path=os.path.join(self.models_dir, data_source),
            entry_name=f"{name}.yaml",
        )

    async def _load_raw_dataset_dict(
        self, *, name: str, data_source: str,
    ) -> dict | None:
        """Read the on-disk YAML verbatim (no migration / no
        validation) for sibling-hop resolution during the legacy-``__``
        rewrite. Returns ``None`` when the file is absent or not a mapping."""
        try:
            path = self._dataset_path(data_source, name)
        except ValueError:  # not a storable dataset name, e.g. a foreign ``orders.v1.yaml``
            return None
        if not self._dataset_entry_exists(data_source=data_source, name=name):
            return None
        try:
            with open(path) as f:  # NOSONAR(S7493) — local read
                raw = parse_document_text(f.read())
        except (FileNotFoundError, UnreadableDocumentError):
            return None
        return raw if isinstance(raw, dict) else None

    async def _write_raw_dataset_dict(self, *, name: str, data_source: str, data: dict) -> None:
        path = self._dataset_path(data_source, name)
        self._dataset_cache.pop(path, None)
        _atomic_write_yaml(path=path, data=data)
        self._forget_raw(data_source=data_source, name=name)

    async def _raw_datasource_dicts(self) -> dict[str, dict]:
        out: dict[str, dict] = {}
        if not os.path.isdir(self.datasources_dir):
            return out
        for filename in sorted(os.listdir(self.datasources_dir)):
            name = filename.removesuffix(".yaml")
            if name == filename:
                continue
            try:
                with open(self._datasource_path(name), encoding="utf-8") as f:  # NOSONAR(S7493) — local read
                    data = parse_document_text(f.read())
            except (ValueError, OSError):  # ValueError: a name the store refuses, or unreadable text
                continue
            if isinstance(data, dict):
                out[name] = data
        return out

    async def _write_raw_datasource_dict(self, *, name: str, data: dict) -> None:
        path = self._datasource_path(name)
        self._datasource_cache.pop(path, None)
        _atomic_write_yaml(path=path, data=data)

    async def _raw_memory_dicts(self) -> dict[str, dict]:
        out: dict[str, dict] = {}
        for memory_id in self._memory_ids_on_disk():
            try:
                with open(self._memory_md_path(memory_id), encoding="utf-8") as f:  # NOSONAR(S7493) — local read
                    out[memory_id] = _md_to_memory_dict(memory_id, f.read())
            except (OSError, UnicodeDecodeError, UnreadableDocumentError):
                continue
        return out

    async def _write_raw_memory_dict(self, *, memory_id: str, data: dict) -> None:
        with self._memories_file_lock():
            _atomic_write_text(path=self._memory_md_path(memory_id), text=_memory_dict_to_md(data))

    # ---- dataset CRUD ------------------------------------------------------

    async def _save_dataset_impl(self, dataset: SlayerDataset) -> None:
        target_dir = os.path.join(self.models_dir, dataset.data_source)
        os.makedirs(target_dir, exist_ok=True)
        path = os.path.join(target_dir, f"{dataset.name}.yaml")
        data = without_none(dataset.model_dump(mode="json"))
        self._dataset_cache.pop(path, None)  # Evict before the write
        _atomic_write_yaml(path=path, data=data)

    async def _list_all_dataset_identities(self) -> list[tuple[str, str]]:
        result: list[tuple[str, str]] = []
        if not os.path.isdir(self.models_dir):
            return result
        for ds in sorted(os.listdir(self.models_dir)):
            ds_dir = os.path.join(self.models_dir, ds)
            if not os.path.isdir(ds_dir):
                continue
            retired = self._retired(ds) if self._valid_data_source(ds) else set()
            for filename in sorted(os.listdir(ds_dir)):
                if filename.endswith((".yaml", ".yml")) and filename.rsplit(".", 1)[0] not in retired:
                    result.append((ds, filename.rsplit(".", 1)[0]))
        return result

    @staticmethod
    def _valid_data_source(name: str) -> bool:
        try:
            _validate_path_component(name, kind=DATASOURCE_NAME)
        except ValueError:
            return False
        return True

    async def get_dataset(
        self,
        name: str,
        data_source: str | None = None,
    ) -> SlayerDataset | None:
        target = await self._resolve_target_or_none(name, data_source=data_source)
        if target is None:
            return None
        data_source, name = target
        try:
            path = self._dataset_path(data_source, name)  # NOSONAR(S6549) — both components validated here
        except ValueError:  # a name only the stored format holds
            return None
        if not self._dataset_entry_exists(data_source=data_source, name=name) or name in self._retired(data_source):
            self._dataset_cache.pop(path, None)  # Evict on external delete
            return None
        try:
            key_before = stat_key(path)
        except FileNotFoundError:  # deleted between the existence check and the stat
            self._dataset_cache.pop(path, None)
            return None
        cached = self._dataset_cache.get(path)
        if cached is not None and cached[0] == key_before:
            return cached[1].model_copy(deep=True)
        try:
            with open(path) as f:  # NOSONAR(S2083,S8707,S7493) — path from _model_path, which validates both components; sync I/O by design
                text = f.read()
        except FileNotFoundError:  # deleted between the stat and the open
            self._dataset_cache.pop(path, None)
            return None
        with stored_document_boundary(kind="dataset", name=name, data_source=data_source):
            try:
                data = parse_document_text(text)
            except UnreadableDocumentError as exc:
                # e.g. a file truncated mid-write by a full disk.
                raise ValueError(
                    f"invalid YAML in {path} — {exc}. Delete the file and re-run "
                    f"`slayer ingest` to recreate it."
                ) from exc
            dataset, changes = await self._loaded_dataset(name=name, data=data, data_source=data_source)
        # Admit only a stable read of a current document: an older one upgrades in
        # memory on every load until it is stored upgraded.
        admit = _cache_admit(path=path, key_before=key_before)
        if admit is not None and not changes and not any(c.sql is not None for c in dataset.fields):
            self._dataset_cache[path] = (admit, dataset)
        return dataset.model_copy(deep=True)

    async def _delete_dataset_row(
        self, *, data_source: str, name: str,
    ) -> bool:
        self._dataset_cache.pop(self._dataset_path(data_source, name), None)
        # Exact match — os.remove would otherwise hit a case-variant sibling.
        if not self._dataset_entry_exists(data_source=data_source, name=name):
            return False
        os.remove(self._dataset_path(data_source, name))
        return True

    async def update_field_sampled(
        self,
        *,
        data_source: str,
        dataset_name: str,
        field_name: str,
        sampled: str | None,
        sampled_values: list[str] | None,
        distinct_count: int | None,
    ) -> None:
        path = self._dataset_path(data_source, dataset_name)
        self._dataset_cache.pop(path, None)  # Evict before the write
        if not self._dataset_entry_exists(data_source=data_source, name=dataset_name):
            raise ValueError(
                f"update_field_sampled: dataset {dataset_name!r} in datasource "
                f"{data_source!r} not found."
            )
        with open(path) as f:  # NOSONAR(S7493) — YAMLStorage uses sync I/O inside async by design
            data = parse_document_text(f.read()) or {}
        _write_dataset_sample(data, data_source=data_source, dataset_name=dataset_name, field_name=field_name,
                              sampled=sampled, sampled_values=sampled_values, distinct_count=distinct_count)
        _atomic_write_yaml(path=path, data=data)
        self._forget_raw(data_source=data_source, name=dataset_name)

    # ---- the stored format: one folder of Ossie documents per datasource ---

    def _folder_root(self, data_source: str) -> str:
        _validate_path_component(data_source, kind=DATASOURCE_NAME)
        return os.path.join(self.semantic_models_dir, data_source)

    def _folder_exists(self, data_source: str) -> bool:
        """Whether ``data_source``'s folder exists under exactly that name: a case variant is another datasource's."""
        return os.path.isdir(self._folder_root(data_source)) and _exact_entry_exists(
            dir_path=self.semantic_models_dir, entry_name=data_source)

    def _ensure_folder(self, data_source: str) -> str:
        """``data_source``'s folder, created durably when absent; refused when it would alias another's by case."""
        root = self._folder_root(data_source)
        if self._folder_exists(data_source):
            return root
        if os.path.isdir(root):
            held = next(e for e in os.listdir(self.semantic_models_dir) if e.casefold() == data_source.casefold())
            raise IdCollisionError(kind="datasource", new_id=data_source, existing_id=held)
        parent_held = os.path.isdir(self.semantic_models_dir)
        os.makedirs(root, exist_ok=True)
        _fsync_dir(self.semantic_models_dir)
        if not parent_held:
            _fsync_dir(self.base_dir)
        return root

    async def _folder_data_sources(self) -> list[str]:
        if not os.path.isdir(self.semantic_models_dir):
            return []
        return sorted(d for d in os.listdir(self.semantic_models_dir)
                      if self._valid_data_source(d) and os.path.isdir(os.path.join(self.semantic_models_dir, d)))

    def _pending(self, data_source: str) -> FolderWrite | None:
        """The datasource folder's pending journal, if any."""
        path = os.path.join(self._folder_root(data_source), JOURNAL)
        try:
            with open(path, encoding="utf-8") as f:  # NOSONAR(S7493) — local read
                return pending_journal(f.read())
        except (FileNotFoundError, NotADirectoryError):
            return None

    def _retired(self, data_source: str) -> set[str]:
        pending = self._pending(data_source) if self._folder_exists(data_source) else None
        return set(pending.retired) if pending is not None else set()

    def _read_folder_sync(self, data_source: str) -> Folder:
        """``data_source``'s documents (a pending journal read as completed), re-reading only the files whose stat
        changed or is racy."""
        snapshots = self._snapshots()
        for _ in range(_SNAPSHOT_TRIES):
            generation = snapshots.begin()
            held = snapshots.get(data_source)
            swept = self._swept(data_source, held=held, generation=generation)
            if swept is not None:
                if swept is not held:
                    snapshots.publish(data_source, swept)
                return self._with_pending(data_source, swept.folder)
        raise OSError(f"the documents of datasource {data_source!r} kept changing while read")

    def _with_pending(self, data_source: str, folder: Folder) -> Folder:
        pending = self._pending(data_source) if self._folder_exists(data_source) else None
        return applied(folder, pending).model_copy(update={"pending": True}) if pending is not None else folder

    def _swept(self, data_source: str, *, held: Snapshot | None, generation: int) -> Snapshot | None:
        """The folder as it is now, sharing ``held``'s versions of unchanged files (``held`` itself when nothing
        changed); ``None`` when its membership changed while read."""
        root = self._folder_root(data_source)
        if not self._folder_exists(data_source):
            return Snapshot(folder=Folder(data_source=data_source), generation=generation)
        real_root = os.path.realpath(root)
        entries = _document_entries(root)
        known = held.versions if held is not None else {}
        texts: dict[str, str] = {}
        problems: dict[str, str] = {}
        versions: dict[str, FileVersion] = {}
        for entry in entries:
            version, problem = _entry_version(os.path.join(root, entry), real_root=real_root, held=known.get(entry))
            if version is not None:
                texts[entry], versions[entry] = version.text, version
            else:
                problems[entry] = problem
        if _document_entries(root) != entries:
            return None
        if held is not None and texts == held.folder.texts and problems == held.folder.problems:
            return held if versions == known else held.model_copy(update={"versions": versions})
        return Snapshot(folder=Folder(data_source=data_source, texts=texts, problems=problems), versions=versions,
                        generation=generation)

    async def _read_stored_folder(self, data_source: str) -> Folder:
        return self._read_folder_sync(data_source)

    @contextlib.contextmanager
    def _folder_lock(self, data_source: str) -> Generator[None, None, None]:
        """The datasource folder's lock, serialising every write to its documents."""
        if _fcntl is None:
            yield
            return
        with _dir_lock(self._ensure_folder(data_source)):
            yield

    async def _write_pending(self, data_source: str) -> bool:
        return self._folder_exists(data_source) and self._pending(data_source) is not None

    async def _complete_pending(self, data_source: str) -> None:
        if self._folder_exists(data_source) and self._pending(data_source) is not None:
            await self._write_folder(data_source, lambda _folder: FolderWrite())

    def _legacy_raw(self, *, data_source: str, name: str) -> dict | None:
        if not self._dataset_entry_exists(data_source=data_source, name=name):
            return None
        try:
            with open(self._dataset_path(data_source, name), encoding="utf-8") as f:  # NOSONAR(S7493) — local read
                raw = parse_document_text(f.read())
        except (OSError, UnreadableDocumentError):
            return None
        return raw if isinstance(raw, dict) else None

    def _config_raw(self, data_source: str) -> dict | None:
        """``data_source``'s stored config as written; ``None`` when there is none or it does not read."""
        try:
            with open(self._datasource_path(data_source), encoding="utf-8") as f:  # NOSONAR(S7493) — local read
                raw = parse_document_text(f.read())
        except (ValueError, OSError):  # ValueError: a name the store refuses, or unreadable text
            return None
        return raw if isinstance(raw, dict) else None

    async def _write_folder(self, data_source: str, plan: Callable[[Folder], FolderWrite], *,
                            legacy: Sequence[str] = ()) -> None:
        root = self._folder_root(data_source)
        with self._folder_lock(data_source):
            self._complete_journal(data_source)
            folder = self._read_folder_sync(data_source)
            raws = {name: self._legacy_raw(data_source=data_source, name=name) for name in legacy}
            write = plan(folder.model_copy(update={"legacy": raws, "datasource": self._config_raw(data_source)})
                         ).against(folder)
            if write.empty():
                return
            self._ensure_folder(data_source)  # where no lock made it
            journal = os.path.join(root, JOURNAL) if write.steps() > 1 else None
            if journal is not None:
                _atomic_write_text(path=journal, text=journal_text(write), temp_dir=self._staging())
            started = time.time_ns()
            self._perform(data_source, write)
            if journal is not None:
                os.unlink(journal)
                _fsync_dir(root)
            self._record(data_source, folder=folder, write=write, started=started)

    def _complete_journal(self, data_source: str) -> None:
        """Finish the write a crash left pending in ``data_source``'s folder; the caller holds its lock."""
        pending = self._pending(data_source) if self._folder_exists(data_source) else None
        if pending is not None:
            root = self._folder_root(data_source)
            self._perform(data_source, pending)
            os.unlink(os.path.join(root, JOURNAL))
            _fsync_dir(root)

    def _record(self, data_source: str, *, folder: Folder, write: FolderWrite, started: int) -> None:
        """Publish the folder as ``write`` left it: its files read again only once their stat changes or is racy."""
        snapshots = self._snapshots()
        held = snapshots.get(data_source)
        root = self._folder_root(data_source)
        versions = dict(held.versions) if held is not None and held.folder.texts == folder.texts else {}
        for file in write.deletes:
            versions.pop(file, None)
        for file, text in write.ordered_writes():
            try:
                versions[file] = FileVersion(text=text, stamp=stat_key(os.path.join(root, file)), read_at_ns=started)
            except OSError:
                versions.pop(file, None)
        texts = {**{f: t for f, t in folder.texts.items() if f not in write.deletes}, **dict(write.ordered_writes())}
        if versions.keys() - texts.keys() or any(texts[f] != v.text for f, v in versions.items()):
            return
        problems = {f: p for f, p in folder.problems.items() if f not in texts and f not in write.deletes}
        snapshots.publish(data_source, Snapshot(folder=Folder(data_source=data_source, texts=texts, problems=problems),
                                                versions=versions, generation=snapshots.begin()))

    def _staging(self) -> str:
        """Where document writes stage their temp files: outside every datasource folder, so a write stopped before its
        replace leaves the folder as it was."""
        path = os.path.join(self.base_dir, ".staging")
        os.makedirs(path, exist_ok=True)
        return path

    def _perform(self, data_source: str, write: FolderWrite) -> None:
        """Apply ``write``'s file changes in their order; repeatable (a journal's completion re-runs them)."""
        root = self._folder_root(data_source)
        for file, text in write.ordered_writes():
            _atomic_write_text(path=os.path.join(root, file), text=text, temp_dir=self._staging())
        emptied: set[str] = set()
        for file in write.deletes:
            path = os.path.join(root, file)
            if _exact_entry_exists(dir_path=root, entry_name=file) and (os.path.islink(path) or os.path.isfile(path)):
                os.unlink(path)
                emptied.add(root)
        for name in write.retired:
            path = self._dataset_path(data_source, name)
            self._dataset_cache.pop(path, None)
            if self._dataset_entry_exists(data_source=data_source, name=name):
                os.unlink(path)
                emptied.add(os.path.dirname(path))
        for dir_path in sorted(emptied):  # durable before the journal goes
            _fsync_dir(dir_path)
        if write.datasource is not None:
            path = self._datasource_path(data_source)
            self._datasource_cache.pop(path, None)
            _atomic_write_yaml(path=path, data=write.datasource)

    # ---- ontology and mapping documents ------------------------------------

    def _ontology_path(self, name: str) -> str:
        _validate_path_component(name, kind=ONTOLOGY_NAME)
        return os.path.join(self.ontologies_dir, f"{name}.yaml")

    def _mapping_path(self, data_source: str, name: str) -> str:
        _validate_path_component(data_source, kind=DATASOURCE_NAME)
        _validate_path_component(name, kind=MAPPING_NAME)
        return os.path.join(self.ontology_mappings_dir, data_source, f"{name}.yaml")

    @staticmethod
    def _read_text(*, dir_path: str, entry: str) -> str | None:
        if not _exact_entry_exists(dir_path=dir_path, entry_name=entry):
            return None
        try:
            with open(os.path.join(dir_path, entry), encoding="utf-8", newline="") as f:  # NOSONAR(S7493) — local read
                return f.read()
        except FileNotFoundError:
            return None

    @staticmethod
    def _remove(*, dir_path: str, entry: str) -> bool:
        if not _exact_entry_exists(dir_path=dir_path, entry_name=entry):
            return False
        os.remove(os.path.join(dir_path, entry))
        return True

    @contextlib.contextmanager
    def _ontologies_lock(self) -> Generator[None, None, None]:
        """Serialises every ontology write, so a compare-and-swap is atomic."""
        os.makedirs(self.ontologies_dir, exist_ok=True)
        with _dir_lock(self.ontologies_dir):
            yield

    async def _save_ontology_text_impl(self, *, name: str, text: str) -> None:
        path = self._ontology_path(name)
        with self._ontologies_lock():
            _atomic_write_text(path=path, text=text)

    async def _write_ontology_text_if_unchanged(self, *, name: str, expected: str, text: str) -> bool:
        path = self._ontology_path(name)
        with self._ontologies_lock():
            if self._read_text(dir_path=self.ontologies_dir, entry=f"{name}.yaml") != expected:
                return False
            _atomic_write_text(path=path, text=text)
            return True

    async def _get_ontology_text_impl(self, *, name: str) -> str | None:
        self._ontology_path(name)
        return self._read_text(dir_path=self.ontologies_dir, entry=f"{name}.yaml")

    async def _list_ontology_names(self) -> list[str]:
        if not os.path.isdir(self.ontologies_dir):
            return []
        return sorted(f[:-5] for f in os.listdir(self.ontologies_dir) if f.endswith(".yaml"))

    async def _delete_ontology_row(self, *, name: str) -> bool:
        self._ontology_path(name)
        if not os.path.isdir(self.ontologies_dir):
            return False
        with self._ontologies_lock():
            return self._remove(dir_path=self.ontologies_dir, entry=f"{name}.yaml")

    async def _save_ontology_mapping_text_impl(self, *, data_source: str, name: str, text: str) -> None:
        path = self._mapping_path(data_source, name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        _atomic_write_text(path=path, text=text)

    async def _get_ontology_mapping_text_impl(self, *, data_source: str, name: str) -> str | None:
        self._mapping_path(data_source, name)
        if not _exact_entry_exists(dir_path=self.ontology_mappings_dir, entry_name=data_source):
            return None
        return self._read_text(dir_path=os.path.join(self.ontology_mappings_dir, data_source), entry=f"{name}.yaml")

    async def _list_ontology_mapping_identities(self) -> list[tuple[str, str]]:
        if not os.path.isdir(self.ontology_mappings_dir):
            return []
        out: list[tuple[str, str]] = []
        for ds in sorted(os.listdir(self.ontology_mappings_dir)):
            ds_dir = os.path.join(self.ontology_mappings_dir, ds)
            if os.path.isdir(ds_dir):
                out += [(ds, f[:-5]) for f in sorted(os.listdir(ds_dir)) if f.endswith(".yaml")]
        return out

    async def _delete_ontology_mapping_row(self, *, data_source: str, name: str) -> bool:
        self._mapping_path(data_source, name)
        if not _exact_entry_exists(dir_path=self.ontology_mappings_dir, entry_name=data_source):
            return False
        return self._remove(dir_path=os.path.join(self.ontology_mappings_dir, data_source), entry=f"{name}.yaml")

    # ---- datasource CRUD ---------------------------------------------------

    async def _save_datasource_impl(self, datasource: DatasourceConfig) -> None:
        await self.check_datasource_id_collision(datasource.name)
        path = self._datasource_path(datasource.name)
        data = without_none(datasource.model_dump(mode="json"))
        if not self._folder_exists(datasource.name):
            self._datasource_cache.pop(path, None)  # Evict before the write
            _atomic_write_yaml(path=path, data=data)
            return
        # Under the folder lock, after any pending journal: its later replay would write the config it planned from.
        with self._folder_lock(datasource.name):
            self._complete_journal(datasource.name)
            self._datasource_cache.pop(path, None)
            _atomic_write_yaml(path=path, data=data)

    async def get_datasource(self, name: str) -> DatasourceConfig | None:
        path = self._datasource_path(name)
        if not _exact_entry_exists(
            dir_path=self.datasources_dir, entry_name=f"{name}.yaml",
        ):
            self._datasource_cache.pop(path, None)  # Evict on external delete
            return None
        try:
            key = stat_key(path)
        except FileNotFoundError:  # deleted between the existence check and the stat
            self._datasource_cache.pop(path, None)
            return None
        cached = self._datasource_cache.get(path)
        try:
            # Cache the UNRESOLVED config so env vars stay live and each
            # handout is a fresh object; resolve_env_vars() stays inside this try
            # so a ValidationError from its reconstruction is still wrapped.
            if cached is not None and cached[0] == key:
                ds = cached[1]
            else:
                with open(path) as f:  # NOSONAR(S2083,S8707,S7493) — path from _datasource_path, which validates the name; sync I/O by design
                    data = parse_document_text(f.read())
                ds = await self._datasource_from_stored(name=name, data=data)
                admit = _cache_admit(path=path, key_before=key)  # skip if changed mid-read
                if admit is not None:
                    self._datasource_cache[path] = (admit, ds)
            return ds.resolve_env_vars()
        except FileNotFoundError:  # deleted between the stat and the open
            self._datasource_cache.pop(path, None)
            return None
        except UnreadableDocumentError as exc:
            raise ValueError(
                f"Datasource '{name}': invalid YAML in {path} — {exc}"
            ) from exc
        except ValidationError as exc:
            raise ValueError(
                f"Datasource '{name}': invalid config — {exc}"
            ) from exc

    async def list_datasources(self) -> list[str]:
        result = []
        if not os.path.isdir(self.datasources_dir):  # a store opened read-only may lack it
            return result
        for filename in sorted(os.listdir(self.datasources_dir)):
            if filename.endswith((".yaml", ".yml")):
                result.append(filename.rsplit(".", 1)[0])
        return result

    async def _delete_datasource_row(self, name: str) -> bool:
        path = self._datasource_path(name)
        self._datasource_cache.pop(path, None)  # Evict before the delete
        if not _exact_entry_exists(
            dir_path=self.datasources_dir, entry_name=f"{name}.yaml",
        ):
            return False
        os.remove(path)
        return True

    # ---- datasource priority -----------------------------------------------

    async def get_datasource_priority(self) -> list[str]:
        if not os.path.exists(self._priority_path):
            return []
        with open(self._priority_path) as f:  # NOSONAR(S7493) — YAMLStorage uses sync I/O inside async by design (CLAUDE.md, Async Architecture)
            data = parse_document_text(f.read()) or {}
        priority = data.get("priority", [])
        if not isinstance(priority, list):
            return []
        return [str(p) for p in priority]

    async def _set_datasource_priority_raw(self, priority: list[str]) -> None:
        _atomic_write_yaml(
            path=self._priority_path,
            data={"priority": list(priority)},
        )

    # ---- memories -------------------------------------------

    @staticmethod
    def _is_int_shaped_id(value: Any) -> bool:
        """Pure-digit, no-leading-zero id form. ``"0"`` counts
        but ``"001"`` and ``"42abc"`` do not."""
        if not isinstance(value, str) or not value:
            return False
        if not value.isdigit():
            return False
        if value != "0" and value.startswith("0"):
            return False
        return True

    def _memory_md_path(self, memory_id: str) -> str:
        # Validate the id charset before it becomes a path component. save_memory
        # already validates, but get_memory / delete_memory feed a raw id here —
        # without this an id like "../secret" would escape the memories/ dir
        # (CWE-22). The forbidden set includes "/" and "\\", so a valid id is
        # always a single safe path segment.
        _validate_memory_id_charset(memory_id)
        return os.path.join(self._memories_dir, f"{memory_id}.md")

    def _memory_ids_on_disk(self) -> list[str]:
        """Every id with a ``memories/<id>.md`` file (stems, ``.md`` stripped)."""
        if not os.path.isdir(self._memories_dir):
            return []
        return [
            fname[: -len(".md")]
            for fname in os.listdir(self._memories_dir)
            if fname.endswith(".md")
        ]

    async def _next_memory_seq(self) -> str:
        """Next int-shaped id from the ``memories/`` dir stems.
        Non-int stems (``help.intro``, ``kb.policy.42``, ``001``) are ignored.
        Called under the memories lock via the ``save_memory`` override, so
        allocation + write is atomic.
        """
        max_id = 0
        for mid in self._memory_ids_on_disk():
            if self._is_int_shaped_id(mid):
                max_id = max(max_id, int(mid))
        return str(max_id + 1)

    def _normalize_legacy_rows(
        self, rows: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """Legacy dedupe — now used only by the one-time
        ``memories.yaml`` → per-file migration. Delegates to the module-level
        implementation."""
        return _normalize_legacy_memory_rows(rows)

    @staticmethod
    def _rows_content_equal(a: dict[str, Any], b: dict[str, Any]) -> bool:
        # "content" excludes ``created_at`` — two legacy rows for
        # the same logical memory may carry different timestamps (e.g. one
        # written on int-id v1, then re-saved as str on v2). The plan's
        # "fail loud if content differs" rule covers the actually-lossy
        # case (different learning / entities / attached query).
        # ``description`` is part of the persisted content too.
        keys = ("learning", "description", "entities", "query", "query_statement")
        return all(a.get(k) == b.get(k) for k in keys)

    async def save_memory(  # noqa: A002 — mirrors the base signature
        self,
        *,
        learning: str,
        entities: list[str],
        query: Any = None,
        id: str | None = None,  # noqa: A002
        description: str | None = None,
        query_statement: str | None = None,
    ) -> Memory:
        # Hold the reentrant memories lock across the whole
        # allocate-and-write transaction. base.save_memory does
        # ``_next_memory_seq()`` then ``_save_memory_row()`` as two steps;
        # locking only the seq call would let two concurrent id=None saves
        # pick the same int id and clobber. base.save_memory never awaits a
        # yielding coroutine, so the lock is not held across an event-loop
        # yield (the reentrant depth counter stays consistent).
        with self._memories_file_lock():
            return await super().save_memory(
                learning=learning, entities=entities, query=query,
                id=id, description=description, query_statement=query_statement,
            )

    async def _save_memory_row(self, memory: Memory) -> None:
        with self._memories_file_lock():
            os.makedirs(self._memories_dir, exist_ok=True)
            _atomic_write_text(
                path=self._memory_md_path(memory.id),
                text=_memory_to_md(memory),
            )

    async def _get_memory_row(self, memory_id: str) -> Memory | None:
        return await self._read_memory_file(memory_id)

    async def _read_memory_file(self, memory_id: str) -> Memory | None:
        # Lock-free read: writes are atomic (temp + os.replace), so a reader
        # always sees a complete old-or-new file. A concurrent delete between
        # the check and the open surfaces as FileNotFoundError → treat as
        # "missing" (return None) rather than crash.
        path = self._memory_md_path(memory_id)
        # Filename IS the identity; exact check keeps a case-variant
        # lookup from opening the wrong file.
        if not _exact_entry_exists(
            dir_path=self._memories_dir, entry_name=f"{memory_id}.md",
        ):
            return None
        try:
            with open(path, "rb") as f:  # NOSONAR(S7493) — sync I/O in async by design
                raw = f.read()
        except FileNotFoundError:
            return None
        return await self._memory_from_stored(
            memory_id=memory_id, decode=lambda: _md_to_memory_dict(memory_id, _decoded_text(raw)))

    async def _memory_ids(self) -> list[str]:
        return self._memory_ids_on_disk()

    async def _list_memories_rows(
        self, *, entities: list[str] | None
    ) -> Loaded[Memory]:
        memories: list[Memory] = []
        errors: list[StoredDocumentLoadError] = []
        for mid in self._memory_ids_on_disk():
            try:
                memory = await self._read_memory_file(mid)
            except StoredDocumentLoadError as exc:
                errors.append(exc)
                continue
            if memory is not None:  # None: deleted between listdir and open (lock-free read)
                memories.append(memory)
        # Deterministic order for the tantivy num_threads=1 doc-id tiebreak
        # and the search "newest" fallback (which re-sorts by recency anyway).
        memories.sort(key=lambda m: (m.created_at, m.id))
        if entities is None:
            return memories, errors
        wanted = set(entities)
        return [m for m in memories if wanted & set(m.effective_entities)], errors

    async def _delete_memory_row(self, memory_id: str) -> bool:
        with self._memories_file_lock():
            path = self._memory_md_path(memory_id)
            if not _exact_entry_exists(
                dir_path=self._memories_dir, entry_name=f"{memory_id}.md",
            ):
                return False
            os.remove(path)
            return True

    @contextlib.contextmanager
    def _memories_file_lock(self) -> Generator[None, None, None]:
        """Reentrant advisory lock over ALL memory mutations
        (allocate+save, save, delete, cascade-strip). A single ``flock`` on
        ``<base_dir>/memories.lock`` is held on one persistent fd; nested
        acquisitions (e.g. delete → cascade → per-row save) bump a depth
        counter and only the outermost release unlocks. No-op without
        ``fcntl`` (Windows, unsupported for the file store). Safe against the
        depth counter because no mutation holds the lock across an event-loop
        yield.
        """
        if _fcntl is None:
            yield
            return
        if self._mem_lock_depth == 0:
            fh = open(self._memories_lock_path, "ab")
            _fcntl.flock(fh.fileno(), _fcntl.LOCK_EX)
            self._mem_lock_fh = fh
        self._mem_lock_depth += 1
        try:
            yield
        finally:
            self._mem_lock_depth -= 1
            if self._mem_lock_depth == 0:
                _fcntl.flock(self._mem_lock_fh.fileno(), _fcntl.LOCK_UN)
                self._mem_lock_fh.close()
                self._mem_lock_fh = None

    async def strip_dangling_entities_from_memories(
        self, *, canonical_id: str,
    ) -> int:
        # YAML override: hold the reentrant lock across the whole cascade walk
        # so concurrent cascades / saves can't interleave. base.strip only
        # reads + writes memory files (no embedding calls), so the lock is not
        # held across an event-loop yield.
        with self._memories_file_lock():
            return await super().strip_dangling_entities_from_memories(
                canonical_id=canonical_id,
            )

    # Embedding CRUD lives in :class:`SidecarEmbeddingsMixin`, which
    # forwards to ``self._embeddings_store`` set in ``__init__`` above.
    # The mixin owns the SQL once and both backends consume it — see
    # ``slayer/storage/sidecar_embedding_store.py``.
