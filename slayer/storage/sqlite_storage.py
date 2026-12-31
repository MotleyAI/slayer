"""SQLite-based storage for datasets and datasources.

v4: the ``models`` table has a composite ``(data_source, name)``
primary key so two datasources can share a table name without collision. A
``settings`` table stores singleton state — currently just the datasource
priority list used to disambiguate bare-name lookups. ``migrate_sqlite_schema``
runs at open time to upgrade legacy v3 single-PK databases in place.
"""

import asyncio
import contextlib
import json
import os
import re
import sqlite3
from collections.abc import Callable, Hashable, Sequence
from typing import Any

from pydantic import ValidationError
from sqlglot import exp

from slayer.core.deprecation import outside_stacklevel, warn_deprecated
from slayer.core.errors import ReadOnlyOpenError, StoredDocumentLoadError, upgrade_needed
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.memories.models import Memory, _validate_memory_id_charset
from slayer.storage.base import (
    DATASOURCE_NAME,
    StorageBackend,
    _validate_path_component,
    _write_dataset_sample,
    without_none,
)
from slayer.storage.content_fingerprint import stat_key
from slayer.storage.document_loading import Loaded, stored_document_boundary
from slayer.storage.folder_documents import FileVersion, FolderDocuments, Snapshot
from slayer.storage.stored_layout import Folder, FolderWrite
from slayer.storage.sidecar_embedding_store import (
    SidecarEmbeddingsMixin,
    SidecarEmbeddingStore,
)
from slayer.storage.sqlite_conn import open_connection, transaction
from slayer.storage.migrations import stamp_stored
from slayer.storage.v4_migration import migrate_sqlite_schema, sqlite_schema_pending


#: How long a store connection waits for another writer's lock before ``database is locked``.
BUSY_TIMEOUT_SECONDS = 30.0
_PRIORITY_KEY = "datasource_priority"
_PRAGMA_FOREIGN_KEYS_ON = "PRAGMA foreign_keys = ON"
_BEGIN_IMMEDIATE = "BEGIN IMMEDIATE"
_SELECT_DATASET = "SELECT data FROM models WHERE data_source = ? AND name = ?"
_UPDATE_DATASET = "UPDATE models SET data = ? WHERE data_source = ? AND name = ?"
_SELECT_MEMORY = "SELECT data FROM memories WHERE id = ?"
_UPDATE_MEMORY = "UPDATE memories SET data = ? WHERE id = ?"
_SELECT_DATASOURCE = "SELECT data FROM datasources WHERE name = ?"
_UPDATE_DATASOURCE = "UPDATE datasources SET data = ? WHERE name = ?"
#: Each stored document kind's row ``data`` read and update, keyed by its identity columns.
_ROW_DATA_STATEMENTS = {
    "dataset": (_SELECT_DATASET, _UPDATE_DATASET),
    "memory": (_SELECT_MEMORY, _UPDATE_MEMORY),
    "datasource": (_SELECT_DATASOURCE, _UPDATE_DATASOURCE),
}


def _decoded_row(raw: str) -> dict | None:
    """A ``models`` row's stored dict; ``None`` when corrupt or not a mapping."""
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


#: The per-datasource revision counter and its triggers: every change to a stored document row of a datasource
#: (``documents``, 2.0 ``semantic_models`` and ``models``) bumps its counter, and a document row records it. Their
#: statements are conflict-free: a trigger's own conflict clauses yield to the firing statement's (``OR REPLACE``).
_REVISION_DDL = (
    ('CREATE TABLE IF NOT EXISTS document_revisions (data_source TEXT PRIMARY KEY, revision INTEGER NOT '
     'NULL)'),
    ('CREATE TRIGGER IF NOT EXISTS documents_revision_insert AFTER INSERT ON documents BEGIN INSERT INTO '
     'document_revisions (data_source, revision) SELECT NEW.data_source, 0 WHERE NOT EXISTS (SELECT 1 FROM '
     'document_revisions WHERE data_source = NEW.data_source); UPDATE document_revisions SET revision = '
     'revision + 1 WHERE data_source = NEW.data_source; UPDATE documents SET revision = (SELECT revision '
     'FROM document_revisions WHERE data_source = NEW.data_source) WHERE data_source = NEW.data_source AND '
     'file_name = NEW.file_name; END'),
    ('CREATE TRIGGER IF NOT EXISTS documents_revision_delete AFTER DELETE ON documents BEGIN INSERT INTO '
     'document_revisions (data_source, revision) SELECT OLD.data_source, 0 WHERE NOT EXISTS (SELECT 1 FROM '
     'document_revisions WHERE data_source = OLD.data_source); UPDATE document_revisions SET revision = '
     'revision + 1 WHERE data_source = OLD.data_source; END'),
    ('CREATE TRIGGER IF NOT EXISTS documents_revision_update AFTER UPDATE OF data_source, file_name, text '
     'ON documents BEGIN INSERT INTO document_revisions (data_source, revision) SELECT OLD.data_source, 0 '
     'WHERE NOT EXISTS (SELECT 1 FROM document_revisions WHERE data_source = OLD.data_source); UPDATE '
     'document_revisions SET revision = revision + 1 WHERE data_source = OLD.data_source; INSERT INTO '
     'document_revisions (data_source, revision) SELECT NEW.data_source, 0 WHERE NOT EXISTS (SELECT 1 FROM '
     'document_revisions WHERE data_source = NEW.data_source); UPDATE document_revisions SET revision = '
     'revision + 1 WHERE data_source = NEW.data_source; UPDATE documents SET revision = (SELECT revision '
     'FROM document_revisions WHERE data_source = NEW.data_source) WHERE data_source = NEW.data_source AND '
     'file_name = NEW.file_name; END'),
    ('CREATE TRIGGER IF NOT EXISTS semantic_models_revision_insert AFTER INSERT ON semantic_models BEGIN '
     'INSERT INTO document_revisions (data_source, revision) SELECT NEW.data_source, 0 WHERE NOT EXISTS '
     '(SELECT 1 FROM document_revisions WHERE data_source = NEW.data_source); UPDATE document_revisions '
     'SET revision = revision + 1 WHERE data_source = NEW.data_source; UPDATE semantic_models SET revision '
     '= (SELECT revision FROM document_revisions WHERE data_source = NEW.data_source) WHERE data_source = '
     'NEW.data_source AND name = NEW.name; END'),
    ('CREATE TRIGGER IF NOT EXISTS semantic_models_revision_delete AFTER DELETE ON semantic_models BEGIN '
     'INSERT INTO document_revisions (data_source, revision) SELECT OLD.data_source, 0 WHERE NOT EXISTS '
     '(SELECT 1 FROM document_revisions WHERE data_source = OLD.data_source); UPDATE document_revisions '
     'SET revision = revision + 1 WHERE data_source = OLD.data_source; END'),
    ('CREATE TRIGGER IF NOT EXISTS semantic_models_revision_update AFTER UPDATE OF data_source, name, text '
     'ON semantic_models BEGIN INSERT INTO document_revisions (data_source, revision) SELECT '
     'OLD.data_source, 0 WHERE NOT EXISTS (SELECT 1 FROM document_revisions WHERE data_source = '
     'OLD.data_source); UPDATE document_revisions SET revision = revision + 1 WHERE data_source = '
     'OLD.data_source; INSERT INTO document_revisions (data_source, revision) SELECT NEW.data_source, 0 '
     'WHERE NOT EXISTS (SELECT 1 FROM document_revisions WHERE data_source = NEW.data_source); UPDATE '
     'document_revisions SET revision = revision + 1 WHERE data_source = NEW.data_source; UPDATE '
     'semantic_models SET revision = (SELECT revision FROM document_revisions WHERE data_source = '
     'NEW.data_source) WHERE data_source = NEW.data_source AND name = NEW.name; END'),
    ('CREATE TRIGGER IF NOT EXISTS models_revision_insert AFTER INSERT ON models BEGIN INSERT INTO '
     'document_revisions (data_source, revision) SELECT NEW.data_source, 0 WHERE NOT EXISTS (SELECT 1 FROM '
     'document_revisions WHERE data_source = NEW.data_source); UPDATE document_revisions SET revision = '
     'revision + 1 WHERE data_source = NEW.data_source; END'),
    ('CREATE TRIGGER IF NOT EXISTS models_revision_delete AFTER DELETE ON models BEGIN INSERT INTO '
     'document_revisions (data_source, revision) SELECT OLD.data_source, 0 WHERE NOT EXISTS (SELECT 1 FROM '
     'document_revisions WHERE data_source = OLD.data_source); UPDATE document_revisions SET revision = '
     'revision + 1 WHERE data_source = OLD.data_source; END'),
    ('CREATE TRIGGER IF NOT EXISTS models_revision_update AFTER UPDATE OF data_source, name, data ON '
     'models BEGIN INSERT INTO document_revisions (data_source, revision) SELECT OLD.data_source, 0 WHERE '
     'NOT EXISTS (SELECT 1 FROM document_revisions WHERE data_source = OLD.data_source); UPDATE '
     'document_revisions SET revision = revision + 1 WHERE data_source = OLD.data_source; INSERT INTO '
     'document_revisions (data_source, revision) SELECT NEW.data_source, 0 WHERE NOT EXISTS (SELECT 1 FROM '
     'document_revisions WHERE data_source = NEW.data_source); UPDATE document_revisions SET revision = '
     'revision + 1 WHERE data_source = NEW.data_source; END'),
)
#: Each document table: whether it has its revision column, adding it, and giving every row one.
_REVISION_STAMPS = (
    ("SELECT COUNT(*) FROM pragma_table_info('documents') WHERE name = 'revision'",
     "ALTER TABLE documents ADD COLUMN revision INTEGER",
     "UPDATE documents SET revision = 0 WHERE revision IS NULL"),
    ("SELECT COUNT(*) FROM pragma_table_info('semantic_models') WHERE name = 'revision'",
     "ALTER TABLE semantic_models ADD COLUMN revision INTEGER",
     "UPDATE semantic_models SET revision = 0 WHERE revision IS NULL"),
)
#: Each document table's rows of a datasource by revision, and the texts of some of them (a JSON list of keys).
_STAMPS = {
    "documents": ("SELECT file_name, revision FROM documents WHERE data_source = ?",
                  "SELECT file_name, text FROM documents WHERE data_source = ? AND file_name IN "
                  "(SELECT value FROM json_each(?))"),
    "semantic_models": ("SELECT name, revision FROM semantic_models WHERE data_source = ?",
                        "SELECT name, text FROM semantic_models WHERE data_source = ? AND name IN "
                        "(SELECT value FROM json_each(?))"),
}


def _with_revisions(db_path: str) -> None:
    """Give a store its revision column, counter and triggers, once; existing rows get a revision."""
    with transaction(db_path, timeout=BUSY_TIMEOUT_SECONDS) as conn:
        for has, add, _ in _REVISION_STAMPS:
            if conn.execute(has).fetchone() == (0,):
                try:
                    conn.execute(add)
                except sqlite3.OperationalError as exc:  # another process added it first
                    if "duplicate column" not in str(exc):
                        raise
        for statement in _REVISION_DDL:
            conn.execute(statement)
        for _, _, backfill in _REVISION_STAMPS:
            conn.execute(backfill)


def _fetched(conn: sqlite3.Connection, *, table: str, data_source: str, names: list[str]) -> dict[str, str]:
    """The texts of rows ``names`` of document table ``table``."""
    if not names:
        return {}
    return dict(conn.execute(_STAMPS[table][1], (data_source, json.dumps(names))))


def _table_versions(conn: sqlite3.Connection, *, table: str, data_source: str, known: dict[str, FileVersion],
                    written: dict[str, str], taken: set[str]) -> dict[str, FileVersion]:
    """Document table ``table``'s rows of ``data_source`` by file (a 2.0 row as ``<name>.yaml``), but ``taken``:
    ``known`` versions while their revision is current, ``written`` texts, the rest fetched."""
    stamps: dict[str, tuple[int, str]] = {}
    for key, revision in conn.execute(_STAMPS[table][0], (data_source,)):
        file = key if table == "documents" else _legacy_file(key)
        if file not in taken:
            stamps[file] = (revision, key)
    changed = [key for file, (revision, key) in stamps.items()
               if file not in written and (file not in known or known[file].stamp != (table, revision))]
    fetched = _fetched(conn, table=table, data_source=data_source, names=changed)
    out: dict[str, FileVersion] = {}
    for file, (revision, key) in stamps.items():
        text = written.get(file, fetched.get(key))
        out[file] = known[file] if text is None else FileVersion(text=text, stamp=(table, revision))
    return out


def _legacy_file(name: str) -> str:
    """The file name a 2.0 ``semantic_models`` row reads under: the 2.0 YAML store's."""
    return f"{name}.yaml"


_CREATED = re.compile(r"CREATE (\w+) IF NOT EXISTS (\w+)")


def _schema_names(statements: Sequence[str], *, kind: str) -> set[str]:
    return {m.group(2) for s in statements if (m := _CREATED.search(s)) and m.group(1) == kind}


#: The tables, indexes and triggers a writable open creates when absent.
_SCHEMA = {
    "table": {"models", "datasources", "semantic_models", "documents", "ontologies", "ontology_mappings", "settings",
              "memories", "memory_entities"} | _schema_names(_REVISION_DDL, kind="TABLE"),
    "index": {"idx_memory_entities_entity"},
    "trigger": _schema_names(_REVISION_DDL, kind="TRIGGER"),
}


class SQLiteStorage(SidecarEmbeddingsMixin, FolderDocuments, StorageBackend):
    def __init__(self, db_path: str, *, read_only: bool = False):
        """``read_only`` opens the store without creating or migrating anything, and refuses every write."""
        self.db_path = db_path
        if read_only:
            self._check_read_only_open()
            self._opened_read_only = db_path
            self._embeddings_store = SidecarEmbeddingStore(db_path=db_path, read_only=True)
            return
        # Idempotent: rebuilds a v3 ``models`` table if needed; no-op on v4.
        if migrate_sqlite_schema(db_path):
            warn_deprecated(
                f"SQLite store {db_path!r} had its models table in the pre-v4 schema, rebuilt on open; "
                f"rebuilding a pre-2.0 store on open is deprecated and removed in SLayer 3.0: "
                f"upgrade older stores with `slayer storage upgrade`",
                removal="3.0", stacklevel=outside_stacklevel())
        self._migrate_memories_to_text_pk()
        self._init_db()
        # The embeddings sidecar owns its own table
        # + index. CREATE-IF-NOT-EXISTS makes co-existence with our own
        # schema trivial.
        self._embeddings_store = SidecarEmbeddingStore(db_path=self.db_path)

    def _transaction(self, **kwargs: Any) -> contextlib.AbstractContextManager[sqlite3.Connection]:
        return transaction(self.db_path, read_only=self._opened_read_only is not None, timeout=BUSY_TIMEOUT_SECONDS,
                           **kwargs)

    def _connection(self, **kwargs: Any) -> contextlib.AbstractContextManager[sqlite3.Connection]:
        return open_connection(self.db_path, read_only=self._opened_read_only is not None,
                               timeout=BUSY_TIMEOUT_SECONDS, **kwargs)

    def _check_read_only_open(self) -> None:
        """Refuse a read-only open of a store that is absent or that a writable open would migrate."""
        if not os.path.isfile(self.db_path):
            raise ReadOnlyOpenError(store=self.db_path, reason="no SQLite store exists there")
        with transaction(self.db_path, read_only=True, timeout=BUSY_TIMEOUT_SECONDS) as conn:
            if sqlite_schema_pending(conn):
                raise upgrade_needed(store=self.db_path, what="its models table has the pre-v4 schema")
            if self._memories_needs_text_pk(conn) or self._memory_entities_needs_text_fk(conn):
                raise upgrade_needed(store=self.db_path, what="its memories tables have integer ids")
            held = set(conn.execute("SELECT type, name FROM sqlite_master"))
            missing = sorted(name for kind, names in _SCHEMA.items() for name in names if (kind, name) not in held)
            if missing:
                raise upgrade_needed(store=self.db_path, what=f"it lacks {', '.join(missing)}")
            if any(conn.execute(has).fetchone() == (0,) for has, _, _ in _REVISION_STAMPS):
                raise upgrade_needed(store=self.db_path, what="its document tables lack their revision column")

    def _migrate_memories_to_text_pk(self) -> None:
        """Rebuild legacy ``memories`` / ``memory_entities``
        tables whose primary key / foreign key columns are INTEGER so
        string ids can be stored.

        Idempotent under partial state: a crash after the first rebuild
        but before the second leaves ``memories.id`` as TEXT and
        ``memory_entities.memory_id`` still INTEGER. The next startup
        must recognise the split state and finish the migration — so we
        check each table independently, and combine both rebuilds into
        a single transaction whenever both need migrating.
        """
        with self._transaction() as conn:
            memories_needs_rebuild = self._memories_needs_text_pk(conn)
            me_needs_rebuild = self._memory_entities_needs_text_fk(conn)
            if not memories_needs_rebuild and not me_needs_rebuild:
                return
            # Combine into one transaction so the cross-table FK rebuild
            # is atomic. Each ALTER/INSERT/DROP gated by the per-table
            # flags above; an empty branch is a no-op (no DDL emitted).
            script_parts: list[str] = ["BEGIN;"]
            if memories_needs_rebuild:
                script_parts.extend([
                    "ALTER TABLE memories RENAME TO _memories_legacy;",
                    "CREATE TABLE memories ("
                    "id TEXT PRIMARY KEY, data TEXT NOT NULL);",
                    "INSERT INTO memories (id, data) "
                    "SELECT CAST(id AS TEXT), data FROM _memories_legacy;",
                    "DROP TABLE _memories_legacy;",
                ])
            if me_needs_rebuild:
                script_parts.extend([
                    "ALTER TABLE memory_entities RENAME TO _memory_entities_legacy;",
                    "CREATE TABLE memory_entities ("
                    "memory_id TEXT NOT NULL REFERENCES memories(id) "
                    "ON DELETE CASCADE, "
                    "entity TEXT NOT NULL, "
                    "PRIMARY KEY (memory_id, entity));",
                    "INSERT INTO memory_entities (memory_id, entity) "
                    "SELECT CAST(memory_id AS TEXT), entity "
                    "FROM _memory_entities_legacy;",
                    "DROP TABLE _memory_entities_legacy;",
                    "CREATE INDEX IF NOT EXISTS idx_memory_entities_entity "
                    "ON memory_entities(entity);",
                ])
            script_parts.append("COMMIT;")
            conn.executescript("\n".join(script_parts))
        warn_deprecated(
            f"SQLite store {self.db_path!r} had memories tables with integer ids, rebuilt on open; "
            f"rebuilding a pre-2.0 store on open is deprecated and removed in SLayer 3.0: "
            f"upgrade older stores with `slayer storage upgrade`",
            removal="3.0", stacklevel=outside_stacklevel())

    @staticmethod
    def _memories_needs_text_pk(conn: sqlite3.Connection) -> bool:
        cur = conn.execute(
            "SELECT name FROM sqlite_master "
            "WHERE type='table' AND name='memories'"
        )
        if cur.fetchone() is None:
            return False
        cur = conn.execute("PRAGMA table_info(memories)")
        cols = cur.fetchall()
        id_col = next((c for c in cols if c[1] == "id"), None)
        return id_col is not None and id_col[2].upper() != "TEXT"

    @staticmethod
    def _memory_entities_needs_text_fk(conn: sqlite3.Connection) -> bool:
        cur = conn.execute(
            "SELECT name FROM sqlite_master "
            "WHERE type='table' AND name='memory_entities'"
        )
        if cur.fetchone() is None:
            return False
        cur = conn.execute("PRAGMA table_info(memory_entities)")
        me_cols = cur.fetchall()
        me_col = next((c for c in me_cols if c[1] == "memory_id"), None)
        return me_col is not None and me_col[2].upper() != "TEXT"

    def _init_db(self) -> None:
        with self._transaction() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS models (
                    data_source TEXT NOT NULL,
                    name TEXT NOT NULL,
                    data TEXT NOT NULL,
                    PRIMARY KEY (data_source, name)
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS datasources (
                    name TEXT PRIMARY KEY,
                    data TEXT NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS semantic_models (
                    data_source TEXT NOT NULL,
                    name TEXT NOT NULL,
                    text TEXT NOT NULL,
                    PRIMARY KEY (data_source, name)
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS documents (
                    data_source TEXT NOT NULL,
                    file_name TEXT NOT NULL,
                    text TEXT NOT NULL,
                    PRIMARY KEY (data_source, file_name)
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ontologies (
                    name TEXT PRIMARY KEY,
                    text TEXT NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ontology_mappings (
                    data_source TEXT NOT NULL,
                    name TEXT NOT NULL,
                    text TEXT NOT NULL,
                    PRIMARY KEY (data_source, name)
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
            """)
            # Unified memories with string ids.
            conn.execute("""
                CREATE TABLE IF NOT EXISTS memories (
                    id TEXT PRIMARY KEY,
                    data TEXT NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS memory_entities (
                    memory_id TEXT NOT NULL REFERENCES memories(id) ON DELETE CASCADE,
                    entity TEXT NOT NULL,
                    PRIMARY KEY (memory_id, entity)
                )
            """)
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_memory_entities_entity "
                "ON memory_entities(entity)"
            )
        _with_revisions(self.db_path)

    # ---- cache keys --------------------------------------------------------

    async def cache_identity(self) -> Hashable:
        return os.path.abspath(self.db_path)

    async def graph_fingerprint(self) -> str | None:
        """The header's file change counter, which every committed write bumps (rollback-journal mode), plus the file's stat."""
        return await asyncio.to_thread(self._fingerprint_sync)

    # --- Sync helpers (run in thread to avoid blocking the event loop) ---

    def _fingerprint_sync(self) -> str:
        with open(self.db_path, "rb") as f:
            counter = f.read(28)[24:28]
        return f"{counter.hex()}:{stat_key(self.db_path)}"

    def _save_dataset_sync(self, dataset: SlayerDataset) -> None:
        data = json.dumps(without_none(dataset.model_dump(mode="json")))
        with self._transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO models (data_source, name, data) VALUES (?, ?, ?)",
                (dataset.data_source, dataset.name, data),
            )

    def _list_all_identities_sync(self) -> list[tuple[str, str]]:
        with self._transaction() as conn:
            rows = conn.execute(
                "SELECT data_source, name FROM models ORDER BY data_source, name"
            ).fetchall()
        return [(r[0], r[1]) for r in rows]

    def _get_dataset_sync(self, data_source: str, name: str) -> str | None:
        with self._transaction() as conn:
            row = conn.execute(
                _SELECT_DATASET,
                (data_source, name),
            ).fetchone()
        return row[0] if row else None

    def _delete_dataset_sync(self, data_source: str, name: str) -> bool:
        with self._transaction() as conn:
            cursor = conn.execute(
                "DELETE FROM models WHERE data_source = ? AND name = ?",
                (data_source, name),
            )
            return cursor.rowcount > 0

    # ---- the stored format: one folder of Ossie documents per datasource ---

    @staticmethod
    def _swept(conn: sqlite3.Connection, data_source: str, *, held: Snapshot | None, generation: int,
               written: dict[str, str] | None = None) -> Snapshot:
        """``data_source``'s documents (a 2.0 ``semantic_models`` row read as ``<name>.yaml``), fetching only the rows
        whose revision changed since ``held`` (``held`` itself when its revision is current); ``written``: rows this
        connection wrote, by file, whose text is known."""
        row = conn.execute("SELECT revision FROM document_revisions WHERE data_source = ?", (data_source,)).fetchone()
        revision = row[0] if row else 0
        if held is not None and held.revision == revision and not written:
            return held
        known = held.versions if held is not None else {}
        versions = _table_versions(conn, table="documents", data_source=data_source, known=known,
                                   written=written or {}, taken=set())
        legacy = _table_versions(conn, table="semantic_models", data_source=data_source, known=known, written={},
                                 taken=set(versions))
        versions.update(legacy)
        texts = {f: v.text for f, v in versions.items()}
        if held is not None and versions == known:
            return Snapshot(folder=held.folder, versions=held.versions, revision=revision, generation=generation)
        return Snapshot(folder=Folder(data_source=data_source, texts=texts, legacy_files=list(legacy)), versions=versions,
                        revision=revision, generation=generation)

    def _read_folder_sync(self, data_source: str) -> Folder:
        snapshots = self._snapshots()
        generation = snapshots.begin()
        held = snapshots.get(data_source)
        with self._connection(isolation_level=None) as conn:
            conn.execute("BEGIN")  # one snapshot of both document tables
            try:
                swept = self._swept(conn, data_source, held=held, generation=generation)
            finally:
                conn.execute("COMMIT")
        if swept is not held:
            snapshots.publish(data_source, swept)
        return swept.folder

    async def _read_stored_folder(self, data_source: str) -> Folder:
        return await asyncio.to_thread(self._read_folder_sync, data_source)

    def _folder_data_sources_sync(self) -> list[str]:
        with self._transaction() as conn:
            rows = conn.execute("SELECT data_source FROM documents UNION SELECT data_source FROM semantic_models "
                                "ORDER BY data_source").fetchall()
        return [r[0] for r in rows]

    async def _folder_data_sources(self) -> list[str]:
        return await asyncio.to_thread(self._folder_data_sources_sync)

    def _write_folder_sync(self, data_source: str, plan: Callable[[Folder], FolderWrite],
                           legacy: Sequence[str]) -> None:
        snapshots = self._snapshots()
        with self._connection(isolation_level=None) as conn:
            conn.execute(_BEGIN_IMMEDIATE)
            try:
                before = self._swept(conn, data_source, held=snapshots.get(data_source), generation=snapshots.begin())
                folder = before.folder
                raws = {}
                for name in legacy:
                    row = conn.execute(_SELECT_DATASET, (data_source, name)).fetchone()
                    raws[name] = _decoded_row(row[0]) if row else None
                config = conn.execute(_SELECT_DATASOURCE, (data_source,)).fetchone()
                write = plan(folder.model_copy(update={
                    "legacy": raws, "datasource": _decoded_row(config[0]) if config else None})).against(folder)
                for file, text in write.ordered_writes():
                    conn.execute("INSERT OR REPLACE INTO documents (data_source, file_name, text) VALUES (?, ?, ?)",
                                 (data_source, file, text))
                for file in [f for f, _ in write.ordered_writes()] + write.deletes:
                    if file.endswith(".yaml"):
                        conn.execute("DELETE FROM semantic_models WHERE data_source = ? AND name = ?",
                                     (data_source, file.removesuffix(".yaml")))
                for file in write.deletes:
                    conn.execute("DELETE FROM documents WHERE data_source = ? AND file_name = ?", (data_source, file))
                for name in write.retired:
                    conn.execute("DELETE FROM models WHERE data_source = ? AND name = ?", (data_source, name))
                if write.datasource is not None:
                    conn.execute(_UPDATE_DATASOURCE, (json.dumps(write.datasource), data_source))
                after = self._swept(conn, data_source, held=before, generation=0,
                                    written=dict(write.ordered_writes())) if not write.empty() else None
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            conn.execute("COMMIT")
        if after is not None:
            snapshots.publish(data_source, after.model_copy(update={"generation": snapshots.begin()}))

    async def _write_folder(self, data_source: str, plan: Callable[[Folder], FolderWrite], *,
                            legacy: Sequence[str] = ()) -> None:
        await asyncio.to_thread(self._write_folder_sync, data_source, plan, legacy)

    # ---- ontology and mapping documents ------------------------------------

    def _write_sync(self, sql: str, params: tuple[str, ...]) -> int:
        with self._transaction() as conn:
            return conn.execute(sql, params).rowcount

    def _rows_sync(self, sql: str, params: tuple[str, ...] = ()) -> list[tuple[Any, ...]]:
        with self._transaction() as conn:
            return [tuple(r) for r in conn.execute(sql, params).fetchall()]

    async def _save_ontology_text_impl(self, *, name: str, text: str) -> None:
        await asyncio.to_thread(self._write_sync, "INSERT OR REPLACE INTO ontologies (name, text) VALUES (?, ?)",
                                (name, text))

    async def _write_ontology_text_if_unchanged(self, *, name: str, expected: str, text: str) -> bool:
        return await asyncio.to_thread(self._write_sync, "UPDATE ontologies SET text = ? WHERE name = ? AND text = ?",
                                       (text, name, expected)) > 0

    async def _get_ontology_text_impl(self, *, name: str) -> str | None:
        rows = await asyncio.to_thread(self._rows_sync, "SELECT text FROM ontologies WHERE name = ?", (name,))
        return rows[0][0] if rows else None

    async def _list_ontology_names(self) -> list[str]:
        return [r[0] for r in await asyncio.to_thread(self._rows_sync, "SELECT name FROM ontologies ORDER BY name")]

    async def _delete_ontology_row(self, *, name: str) -> bool:
        return await asyncio.to_thread(self._write_sync, "DELETE FROM ontologies WHERE name = ?", (name,)) > 0

    async def _save_ontology_mapping_text_impl(self, *, data_source: str, name: str, text: str) -> None:
        await asyncio.to_thread(
            self._write_sync, "INSERT OR REPLACE INTO ontology_mappings (data_source, name, text) VALUES (?, ?, ?)",
            (data_source, name, text))

    async def _get_ontology_mapping_text_impl(self, *, data_source: str, name: str) -> str | None:
        rows = await asyncio.to_thread(
            self._rows_sync, "SELECT text FROM ontology_mappings WHERE data_source = ? AND name = ?", (data_source, name))
        return rows[0][0] if rows else None

    async def _list_ontology_mapping_identities(self) -> list[tuple[str, str]]:
        rows = await asyncio.to_thread(
            self._rows_sync, "SELECT data_source, name FROM ontology_mappings ORDER BY data_source, name")
        return [(r[0], r[1]) for r in rows]

    async def _delete_ontology_mapping_row(self, *, data_source: str, name: str) -> bool:
        deleted = await asyncio.to_thread(
            self._write_sync, "DELETE FROM ontology_mappings WHERE data_source = ? AND name = ?", (data_source, name))
        return deleted > 0

    def _save_datasource_sync(self, datasource: DatasourceConfig) -> None:
        data = json.dumps(without_none(datasource.model_dump(mode="json")))
        with self._transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO datasources (name, data) VALUES (?, ?)",
                (datasource.name, data),
            )

    def _get_datasource_sync(self, name: str) -> str | None:
        with self._transaction() as conn:
            row = conn.execute(
                _SELECT_DATASOURCE, (name,)
            ).fetchone()
        return row[0] if row else None

    def _list_datasources_sync(self) -> list[str]:
        with self._transaction() as conn:
            rows = conn.execute(
                "SELECT name FROM datasources ORDER BY name"
            ).fetchall()
        return [r[0] for r in rows]

    def _delete_datasource_sync(self, name: str) -> bool:
        with self._transaction() as conn:
            cursor = conn.execute(
                "DELETE FROM datasources WHERE name = ?", (name,)
            )
            return cursor.rowcount > 0

    def _get_priority_sync(self) -> list[str]:
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT value FROM settings WHERE key = ?", (_PRIORITY_KEY,)
            ).fetchone()
        if not row:
            return []
        try:
            value = json.loads(row[0])
        except (TypeError, ValueError):
            return []
        if not isinstance(value, list):
            return []
        return [str(p) for p in value]

    def _set_priority_sync(self, priority: list[str]) -> None:
        with self._transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)",
                (_PRIORITY_KEY, json.dumps(list(priority))),
            )

    # --- Async interface ---

    async def _save_dataset_impl(self, dataset: SlayerDataset) -> None:
        await asyncio.to_thread(self._save_dataset_sync, dataset)

    async def _list_all_dataset_identities(self) -> list[tuple[str, str]]:
        return await asyncio.to_thread(self._list_all_identities_sync)

    async def get_dataset(
        self,
        name: str,
        data_source: str | None = None,
    ) -> SlayerDataset | None:
        target = await self._resolve_target_or_none(name, data_source=data_source)
        if target is None:
            return None
        data_source, name = target
        raw = await asyncio.to_thread(self._get_dataset_sync, data_source, name)
        if not raw:
            return None
        with stored_document_boundary(kind="dataset", name=name, data_source=data_source):
            return await self._migrate_and_refine_on_load(
                name=name, data=json.loads(raw), data_source=data_source,
            )

    async def _load_raw_dataset_dict(
        self, *, name: str, data_source: str,
    ) -> dict | None:
        """Read the stored JSON verbatim (no migration / no
        validation) for sibling-hop resolution during the legacy-``__``
        rewrite. Returns ``None`` when the row is absent, corrupt or not a mapping."""
        raw = await asyncio.to_thread(self._get_dataset_sync, data_source, name)
        return _decoded_row(raw) if raw else None

    def _raw_rows_sync(self, sql: str) -> list[tuple[str, dict]]:
        with self._transaction() as conn:
            rows = conn.execute(sql).fetchall()
        out = []
        for key, raw in rows:
            try:
                data = json.loads(raw)
            except ValueError:
                continue
            if isinstance(data, dict):
                out.append((key, data))
        return out

    def _update_sync(self, sql: str, params: tuple) -> None:
        with self._transaction() as conn:
            conn.execute(sql, params)

    async def _write_raw_dataset_dict(self, *, name: str, data_source: str, data: dict) -> None:
        await asyncio.to_thread(
            self._update_sync, _UPDATE_DATASET,
            (json.dumps(data), data_source, name),
        )
        self._forget_raw(data_source=data_source, name=name)

    async def _raw_datasource_dicts(self) -> dict[str, dict]:
        return dict(await asyncio.to_thread(self._raw_rows_sync, "SELECT name, data FROM datasources ORDER BY name"))

    def _write_if_unchanged_sync(self, *, kind: str, params: tuple[str, ...], expected: dict, data: dict) -> bool:
        """``UPDATE`` one row's ``data`` in the transaction that checks it still reads ``expected``."""
        select, update = _ROW_DATA_STATEMENTS[kind]
        with self._connection(isolation_level=None) as conn:
            conn.execute(_BEGIN_IMMEDIATE)
            try:
                row = conn.execute(select, params).fetchone()
                try:
                    current = json.loads(row[0]) if row else None
                except ValueError:
                    current = None
                unchanged = current == expected
                if unchanged:
                    conn.execute(update, (json.dumps(data), *params))
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            conn.execute("COMMIT")
        return unchanged

    async def _write_raw_if_unchanged(
        self, *, kind: str, data_source: str | None, name: str, expected: dict, data: dict,
    ) -> bool:
        if kind == "dataset" and data_source is not None:
            row, params = "dataset", (data_source, name)
        else:
            row, params = ("memory" if kind == "memory" else "datasource"), (name,)
        written = await asyncio.to_thread(self._write_if_unchanged_sync, kind=row, params=params, expected=expected,
                                          data=data)
        if written and kind == "dataset" and data_source is not None:
            self._forget_raw(data_source=data_source, name=name)
        return written

    async def _write_raw_datasource_dict(self, *, name: str, data: dict) -> None:
        await asyncio.to_thread(self._update_sync, _UPDATE_DATASOURCE, (json.dumps(data), name))

    async def _raw_memory_dicts(self) -> dict[str, dict]:
        return dict(await asyncio.to_thread(self._raw_rows_sync, "SELECT id, data FROM memories ORDER BY id"))

    async def _write_raw_memory_dict(self, *, memory_id: str, data: dict) -> None:
        await asyncio.to_thread(self._update_sync, _UPDATE_MEMORY, (json.dumps(data), memory_id))

    async def _delete_dataset_row(
        self, *, data_source: str, name: str,
    ) -> bool:
        return await asyncio.to_thread(self._delete_dataset_sync, data_source, name)

    def _update_field_sampled_sync(
        self, *, data_source: str, dataset_name: str,
        field_name: str, sampled: str | None,
        sampled_values: list[str] | None,
        distinct_count: int | None,
    ) -> None:
        with self._transaction() as conn:
            row = conn.execute(
                _SELECT_DATASET,
                (data_source, dataset_name),
            ).fetchone()
            if not row:
                raise ValueError(
                    f"update_field_sampled: dataset {dataset_name!r} in datasource "
                    f"{data_source!r} not found."
                )
            data = json.loads(row[0])
            _write_dataset_sample(data, data_source=data_source, dataset_name=dataset_name, field_name=field_name,
                                  sampled=sampled, sampled_values=sampled_values, distinct_count=distinct_count)
            conn.execute(
                _UPDATE_DATASET,
                (json.dumps(data), data_source, dataset_name),
            )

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
        await asyncio.to_thread(
            self._update_field_sampled_sync,
            data_source=data_source, dataset_name=dataset_name,
            field_name=field_name, sampled=sampled,
            sampled_values=sampled_values, distinct_count=distinct_count,
        )
        self._forget_raw(data_source=data_source, name=dataset_name)

    async def _save_datasource_impl(self, datasource: DatasourceConfig) -> None:
        await asyncio.to_thread(self._save_datasource_sync, datasource)

    async def get_datasource(self, name: str) -> DatasourceConfig | None:
        # Sanitize the raw name. Mirrors the YAML backend; the
        # SQLite lookup is parameterised so injection isn't the risk —
        # validation here keeps the public ABC contract uniform across
        # backends.
        _validate_path_component(name, kind=DATASOURCE_NAME)
        raw = await asyncio.to_thread(self._get_datasource_sync, name)
        if raw is None:
            return None
        try:
            return await self._datasource_from_stored(name=name, data=json.loads(raw))
        except ValidationError as exc:
            raise ValueError(f"Datasource '{name}': invalid config — {exc}") from exc

    async def list_datasources(self) -> list[str]:
        return await asyncio.to_thread(self._list_datasources_sync)

    async def _delete_datasource_row(self, name: str) -> bool:
        return await asyncio.to_thread(self._delete_datasource_sync, name)

    async def get_datasource_priority(self) -> list[str]:
        return await asyncio.to_thread(self._get_priority_sync)

    async def _set_datasource_priority_raw(self, priority: list[str]) -> None:
        await asyncio.to_thread(self._set_priority_sync, list(priority))

    # ---- memories -------------------------------------------
    #
    # Ids are derived from the ``memories`` table itself, not
    # from a dedicated counter table. ``save_memory`` runs the insert
    # inside a single transaction with ``INSERT ... RETURNING id`` so the
    # id assignment is atomic with the write — SQLite serializes write
    # transactions, so two concurrent ``save_memory`` calls can never
    # both reserve the same id (which would happen if we read
    # ``MAX(id) + 1`` then issued a separate insert).
    #
    # Any legacy ``id_counters`` table on an older DB is left in
    # place as harmless dead data; nothing reads it.

    @staticmethod
    def _is_int_shaped_id(value: Any) -> bool:
        """Allocator predicate: pure-digit, no-leading-zero
        string. ``"0"`` counts; ``"001"`` / ``"42abc"`` do not."""
        if not isinstance(value, str) or not value:
            return False
        if not value.isdigit():
            return False
        if value != "0" and value.startswith("0"):
            return False
        return True

    def _save_memory_atomic_sync(
        self,
        *,
        memory_id: str | None,
        learning: str,
        entities: list[str],
        query: SlayerQuery | None,
        description: str | None = None,
        query_statement: str | None = None,
    ) -> Memory:
        """Reserve / accept an id and persist the new memory inside one
        SQLite transaction. Returns the persisted :class:`Memory`.

        ``memory_id=None`` triggers allocator (max int-shaped
        id + 1); ``memory_id="..."`` is a user-supplied id — upserts on
        collision, preserving ``created_at``.

        Concurrency: opens with ``isolation_level=None`` and starts an
        explicit ``BEGIN IMMEDIATE`` so the SELECT-then-INSERT sequence
        runs under SQLite's write lock. Two concurrent saves block each
        other rather than racing on a stale max.
        """
        # ``isolation_level=None`` puts us in autocommit; the explicit
        # BEGIN IMMEDIATE acquires a write lock at the start of the
        # transaction (cf. SQLite's default deferred BEGIN, which only
        # promotes to a write lock when a write actually happens — by
        # which time another writer may have updated ``memories``).
        # ``open_connection`` (the door) only closes; this path drives its own
        # BEGIN IMMEDIATE / COMMIT / ROLLBACK under autocommit.
        with self._connection(isolation_level=None) as conn:
            conn.execute(_PRAGMA_FOREIGN_KEYS_ON)
            conn.execute(_BEGIN_IMMEDIATE)
            try:
                preserved_created_at = None
                if memory_id is None:
                    memory_id = self._next_memory_seq_sync_from_conn(conn)
                else:
                    existing_row = conn.execute(
                        _SELECT_MEMORY,
                        (memory_id,),
                    ).fetchone()
                    if existing_row is not None:
                        existing_memory = Memory.model_validate(
                            stamp_stored(json.loads(existing_row[0]))
                        )
                        preserved_created_at = existing_memory.created_at
                kwargs: dict[str, Any] = {
                    "id": memory_id,
                    "learning": learning,
                    "description": description,
                    "entities": list(entities),
                    "query": query,
                    "query_statement": query_statement,
                }
                if preserved_created_at is not None:
                    kwargs["created_at"] = preserved_created_at
                memory = Memory(**kwargs)
                conn.execute(
                    "INSERT OR REPLACE INTO memories (id, data) VALUES (?, ?)",
                    (memory_id, json.dumps(without_none(memory.model_dump(mode="json")))),
                )
                conn.execute(
                    "DELETE FROM memory_entities WHERE memory_id = ?",
                    (memory_id,),
                )
                for entity in memory.effective_entities:
                    conn.execute(
                        "INSERT OR IGNORE INTO memory_entities "
                        "(memory_id, entity) VALUES (?, ?)",
                        (memory_id, entity),
                    )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
        return memory

    def _next_memory_seq_sync_from_conn(
        self, conn: sqlite3.Connection,
    ) -> str:
        """Allocator on an open connection (so it can share a write lock
        with the surrounding transaction)."""
        rows = conn.execute("SELECT id FROM memories").fetchall()
        max_id = 0
        for (raw,) in rows:
            value = raw if isinstance(raw, str) else str(raw)
            if self._is_int_shaped_id(value):
                max_id = max(max_id, int(value))
        return str(max_id + 1)

    async def save_memory(
        self,
        *,
        learning: str,
        entities: list[str],
        query: SlayerQuery | None = None,
        id: str | None = None,  # noqa: A002 — public kwarg
        description: str | None = None,
        query_statement: str | None = None,
    ) -> Memory:
        if id is not None:
            _validate_memory_id_charset(id)
        return await asyncio.to_thread(
            self._save_memory_atomic_sync,
            memory_id=id,
            learning=learning,
            entities=list(entities),
            query=query,
            description=description,
            query_statement=query_statement,
        )

    # ``_save_memory_row`` and ``_next_memory_seq`` are kept to satisfy
    # the ABC contract (third-party code or the cascade-strip path that
    # bypasses the public ``save_memory`` API still expect these
    # primitives). The cascade write path calls ``_save_memory_row``
    # directly to avoid triggering ``EmbeddingRetriever.upsert_memory``.

    def _save_memory_sync(self, memory: Memory) -> None:
        data = json.dumps(without_none(memory.model_dump(mode="json")))
        with self._transaction() as conn:
            conn.execute(_PRAGMA_FOREIGN_KEYS_ON)
            conn.execute(
                "INSERT OR REPLACE INTO memories (id, data) VALUES (?, ?)",
                (memory.id, data),
            )
            conn.execute(
                "DELETE FROM memory_entities WHERE memory_id = ?",
                (memory.id,),
            )
            for entity in memory.effective_entities:
                conn.execute(
                    "INSERT OR IGNORE INTO memory_entities "
                    "(memory_id, entity) VALUES (?, ?)",
                    (memory.id, entity),
                )

    async def _save_memory_row(self, memory: Memory) -> None:
        await asyncio.to_thread(self._save_memory_sync, memory)

    def _next_memory_seq_sync(self) -> str:
        with self._transaction() as conn:
            return self._next_memory_seq_sync_from_conn(conn)

    async def _next_memory_seq(self) -> str:
        return await asyncio.to_thread(self._next_memory_seq_sync)

    def _get_memory_sync(self, memory_id: str) -> str | None:
        with self._transaction() as conn:
            row = conn.execute(
                _SELECT_MEMORY, (memory_id,)
            ).fetchone()
        return row[0] if row else None

    async def _get_memory_row(self, memory_id: str) -> Memory | None:
        raw = await asyncio.to_thread(self._get_memory_sync, memory_id)
        return await self._memory_from_stored(memory_id=memory_id, decode=lambda: json.loads(raw)) if raw else None

    def _list_memories_sync(
        self, entities: list[str] | None
    ) -> list[tuple[str, str]]:
        with self._transaction() as conn:
            if entities is None:
                rows = conn.execute(
                    "SELECT id, data FROM memories ORDER BY id"
                ).fetchall()
            elif not entities:
                return []
            else:
                select = (
                    exp.select("m.id", "m.data").distinct().from_("memories AS m")
                    .join("memory_entities AS me", on="me.memory_id = m.id")
                    .where(exp.column("entity", table="me").isin(*(exp.Placeholder() for _ in entities)))
                    .order_by("m.id")
                )
                rows = conn.execute(select.sql(dialect="sqlite"), tuple(entities)).fetchall()
        return [(r[0], r[1]) for r in rows]

    async def _list_memories_rows(
        self, *, entities: list[str] | None
    ) -> Loaded[Memory]:
        memories: list[Memory] = []
        errors: list[StoredDocumentLoadError] = []
        for memory_id, raw in await asyncio.to_thread(self._list_memories_sync, entities):
            try:
                memories.append(await self._memory_from_stored(memory_id=memory_id, decode=lambda r=raw: json.loads(r)))
            except StoredDocumentLoadError as exc:
                errors.append(exc)
        return memories, errors

    def _delete_memory_sync(self, memory_id: str) -> bool:
        with self._transaction() as conn:
            conn.execute(_PRAGMA_FOREIGN_KEYS_ON)
            cursor = conn.execute(
                "DELETE FROM memories WHERE id = ?", (memory_id,)
            )
            return cursor.rowcount > 0

    async def _delete_memory_row(self, memory_id: str) -> bool:
        return await asyncio.to_thread(self._delete_memory_sync, memory_id)

    # Embedding CRUD lives in :class:`SidecarEmbeddingsMixin`, which
    # forwards to ``self._embeddings_store`` set in ``__init__`` above.
    # The mixin owns the SQL once and both backends consume it — see
    # ``slayer/storage/sidecar_embedding_store.py``.
