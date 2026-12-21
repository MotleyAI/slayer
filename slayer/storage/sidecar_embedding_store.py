"""SQLite-backed sidecar for embedding rows.

Owns a single ``embeddings`` table inside the SQLite file at ``db_path``
and exposes the four CRUD methods + two batched variants that the
embedding sidecar contract requires. Both :class:`SQLiteStorage` and
:class:`YAMLStorage` instantiate one and forward their abstract
:class:`StorageBackend` methods to it — so the SQL lives once and the
two backends differ only in where their ``db_path`` points (the main
storage DB for SQLite; ``<base_dir>/embeddings.db`` for YAML).

Connection lifecycle: one ``sqlite_conn.transaction(self.db_path)`` per call —
the one sqlite door, which always closes. Matches the pattern in
:mod:`slayer.storage.sqlite_storage`; no pool.

Cascade semantics for :meth:`delete_for_canonical`:
matches the supplied prefix exactly **or** as a strict dotted-path
descendant (``prefix + "." + …``); a ``memory:<id>`` prefix matches its
sections (``prefix + "#" + …``) instead. Never a character prefix —
``"orders"`` does not match ``"orders_archive"``, ``"memory:4"`` does
not match ``"memory:42"``, ``"memory:notes"`` not ``"memory:notes.q1"``.
"""

from __future__ import annotations

import asyncio
import json
import os
import threading

from sqlglot import exp

from slayer.core.deprecation import outside_stacklevel, warn_deprecated
from slayer.embeddings.models import Embedding
from slayer.storage.ossie_vocabulary_migration import ENTITY_KINDS
from slayer.storage.sqlite_conn import transaction

_FIELDS = ("canonical_id", "embedding_model_name", "entity_kind", "content_hash", "embedding", "created_at")
_MEMORY_PREFIX = "memory:"
_UPSERT = ("INSERT OR REPLACE INTO embeddings (canonical_id, embedding_model_name, entity_kind, content_hash, embedding, "
           "created_at) VALUES (?, ?, ?, ?, ?, ?)")


def descendants_prefix(prefix: str) -> str:
    """The id prefix of ``prefix``'s descendants: a memory's sections (``#``), else dotted children."""
    return prefix + ("#" if prefix.startswith(_MEMORY_PREFIX) else ".")


def _self_or_under(descendants: str) -> tuple[exp.Expr, tuple[object, ...]]:
    """A case-sensitive test for ``canonical_id`` being the id ``descendants`` extends or starting with it, and its
    parameters."""
    canonical = exp.column("canonical_id")
    under = exp.Anonymous(this="substr", expressions=[canonical, exp.Literal.number(1), exp.Placeholder()])
    return (exp.or_(canonical.eq(exp.Placeholder()), under.eq(exp.Placeholder())),
            (descendants[:-1], len(descendants), descendants))


class SidecarEmbeddingStore:
    """SQLite-backed embedding sidecar; ``read_only`` never creates or writes the file, and reads a missing one as
    holding no embeddings."""

    def __init__(self, db_path: str, *, read_only: bool = False) -> None:
        self.db_path = db_path
        self._read_only = read_only
        self._v1_warned = False
        self._v1_lock = threading.Lock()
        if not read_only:
            self._init_db()

    def _holds_table(self) -> bool:
        if not self._read_only:
            return True
        if not os.path.isfile(self.db_path):
            return False
        with transaction(self.db_path, read_only=True) as conn:
            found = conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'embeddings'")
            return found.fetchone() is not None

    # ------------------------------------------------------------------
    # Init
    # ------------------------------------------------------------------

    def _init_db(self) -> None:
        with transaction(self.db_path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS embeddings (
                    canonical_id TEXT NOT NULL,
                    embedding_model_name TEXT NOT NULL,
                    entity_kind TEXT NOT NULL,
                    content_hash TEXT NOT NULL,
                    embedding TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (canonical_id, embedding_model_name)
                )
            """)
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_embeddings_model "
                "ON embeddings(embedding_model_name)"
            )
            converted = conn.executemany(  # pre-2.0 row kinds; the sidecar carries no version
                "UPDATE embeddings SET entity_kind = ? WHERE entity_kind = ?",
                [(new, old) for old, new in ENTITY_KINDS.items()],
            ).rowcount
        if converted and converted > 0:
            self._warn_v1_converted()

    def _warn_v1_converted(self) -> None:
        """One deprecation per store open for reading version-1 embeddings."""
        with self._v1_lock:
            first, self._v1_warned = not self._v1_warned, True
        if first:
            warn_deprecated(
                f"embeddings in {self.db_path!r} are stored at version 1 (pre-2.0 entity kinds), converted when read; "
                f"this conversion is deprecated and removed in SLayer 3.0: "
                f"upgrade older stores with `slayer storage upgrade`",
                removal="3.0", stacklevel=outside_stacklevel())

    # ------------------------------------------------------------------
    # Sync core
    # ------------------------------------------------------------------

    @staticmethod
    def _row_tuple(row: Embedding) -> tuple[str, str, str, str, str, str]:
        return (
            row.canonical_id,
            row.embedding_model_name,
            row.entity_kind,
            row.content_hash,
            json.dumps(row.embedding),
            row.created_at.isoformat(),
        )

    def _row_from_db(self, raw: tuple[str, str, str, str, str, str]) -> Embedding:
        if raw[2] in ENTITY_KINDS:  # a read-only store keeps pre-2.0 kinds
            self._warn_v1_converted()
        return Embedding.model_validate({
            "canonical_id": raw[0],
            "embedding_model_name": raw[1],
            "entity_kind": ENTITY_KINDS.get(raw[2], raw[2]),
            "content_hash": raw[3],
            "embedding": json.loads(raw[4]),
            "created_at": raw[5],
        })

    def _save_sync(self, row: Embedding) -> None:
        with transaction(self.db_path) as conn:
            conn.execute(
                _UPSERT,
                self._row_tuple(row),
            )

    def _save_many_sync(self, rows: list[Embedding]) -> None:
        with transaction(self.db_path) as conn:
            conn.executemany(
                _UPSERT,
                [self._row_tuple(r) for r in rows],
            )

    def _get_sync(
        self, canonical_id: str, embedding_model_name: str,
    ) -> tuple[str, str, str, str, str, str] | None:
        if not self._holds_table():
            return None
        with transaction(self.db_path, read_only=self._read_only) as conn:
            row = conn.execute(
                "SELECT canonical_id, embedding_model_name, entity_kind, "
                "content_hash, embedding, created_at "
                "FROM embeddings "
                "WHERE canonical_id = ? AND embedding_model_name = ?",
                (canonical_id, embedding_model_name),
            ).fetchone()
        return row

    # SQLite's host-parameter limit is 32766 on 3.32+ builds, 250000 on
    # the newest ones — but third-party callers may pass arbitrarily long
    # ``canonical_ids`` lists through the public API. Chunking the IN
    # clause well below the worst-case limit keeps the query safe under
    # every reasonable SQLite build.
    _GET_MANY_CHUNK_SIZE = 900

    def _get_many_sync(
        self,
        canonical_ids: list[str],
        embedding_model_name: str,
    ) -> list[tuple[str, str, str, str, str, str]]:
        rows: list[tuple[str, str, str, str, str, str]] = []
        if not self._holds_table():
            return rows
        with transaction(self.db_path, read_only=self._read_only) as conn:
            for start in range(0, len(canonical_ids), self._GET_MANY_CHUNK_SIZE):
                chunk = canonical_ids[start : start + self._GET_MANY_CHUNK_SIZE]
                select = (
                    exp.select(*_FIELDS).from_("embeddings")
                    .where(exp.column("embedding_model_name").eq(exp.Placeholder()))
                    .where(exp.column("canonical_id").isin(*(exp.Placeholder() for _ in chunk)))
                )
                rows.extend(conn.execute(select.sql(dialect="sqlite"), (embedding_model_name, *chunk)).fetchall())
        return rows

    def _list_sync(
        self, embedding_model_name: str,
    ) -> list[tuple[str, str, str, str, str, str]]:
        if not self._holds_table():
            return []
        with transaction(self.db_path, read_only=self._read_only) as conn:
            rows = conn.execute(
                "SELECT canonical_id, embedding_model_name, entity_kind, "
                "content_hash, embedding, created_at "
                "FROM embeddings "
                "WHERE embedding_model_name = ? "
                "ORDER BY canonical_id",
                (embedding_model_name,),
            ).fetchall()
        return rows

    def _delete_by_prefix_sync(self, prefix: str) -> int:
        matches, params = _self_or_under(descendants_prefix(prefix))
        with transaction(self.db_path) as conn:
            cursor = conn.execute(exp.delete("embeddings").where(matches).sql(dialect="sqlite"), params)
            return int(cursor.rowcount or 0)

    def _under_sync(self, canonical_id: str, embedding_model_name: str) -> list[tuple[str, str, str, str, str, str]]:
        if not self._holds_table():
            return []
        matches, params = _self_or_under(f"{canonical_id}#")
        select = (
            exp.select(*_FIELDS).from_("embeddings")
            .where(exp.column("embedding_model_name").eq(exp.Placeholder()))
            .where(matches)
        )
        with transaction(self.db_path, read_only=self._read_only) as conn:
            return conn.execute(select.sql(dialect="sqlite"), (embedding_model_name, *params)).fetchall()

    def _replace_sync(self, rows: list[Embedding], delete: list[str]) -> None:
        with transaction(self.db_path) as conn:
            for start in range(0, len(delete), self._GET_MANY_CHUNK_SIZE):
                chunk = delete[start : start + self._GET_MANY_CHUNK_SIZE]
                statement = exp.delete("embeddings").where(
                    exp.column("canonical_id").isin(*(exp.Placeholder() for _ in chunk)))
                conn.execute(statement.sql(dialect="sqlite"), tuple(chunk))
            conn.executemany(
                _UPSERT,
                [self._row_tuple(r) for r in rows],
            )

    # ------------------------------------------------------------------
    # Async surface
    # ------------------------------------------------------------------

    async def save(self, row: Embedding) -> None:
        await asyncio.to_thread(self._save_sync, row)

    async def save_many(self, rows: list[Embedding]) -> None:
        if not rows:
            return
        await asyncio.to_thread(self._save_many_sync, list(rows))

    async def get(
        self, *, canonical_id: str, embedding_model_name: str,
    ) -> Embedding | None:
        raw = await asyncio.to_thread(
            self._get_sync, canonical_id, embedding_model_name,
        )
        if raw is None:
            return None
        return self._row_from_db(raw)

    async def get_many(
        self,
        *,
        canonical_ids: list[str],
        embedding_model_name: str,
    ) -> dict[str, Embedding]:
        if not canonical_ids:
            return {}
        raws = await asyncio.to_thread(
            self._get_many_sync, list(canonical_ids), embedding_model_name,
        )
        return {raw[0]: self._row_from_db(raw) for raw in raws}

    async def list_for_model(
        self, *, embedding_model_name: str,
    ) -> list[Embedding]:
        raws = await asyncio.to_thread(
            self._list_sync, embedding_model_name,
        )
        return [self._row_from_db(raw) for raw in raws]

    async def delete_for_canonical(
        self, *, canonical_id_prefix: str,
    ) -> int:
        return await asyncio.to_thread(
            self._delete_by_prefix_sync, canonical_id_prefix,
        )

    async def under(self, *, canonical_id: str, embedding_model_name: str) -> dict[str, Embedding]:
        raws = await asyncio.to_thread(self._under_sync, canonical_id, embedding_model_name)
        return {raw[0]: self._row_from_db(raw) for raw in raws}

    async def replace(self, *, rows: list[Embedding], delete: list[str]) -> None:
        if rows or delete:
            await asyncio.to_thread(self._replace_sync, list(rows), list(delete))


class NoEmbeddingStore:
    """The embedding surface of a store that keeps none: it reads none and discards every write, opening no file."""

    async def save(self, row: Embedding) -> None:  # NOSONAR(S7503) — the awaited embedding surface
        del row

    async def save_many(self, rows: list[Embedding]) -> None:  # NOSONAR(S7503) — the awaited embedding surface
        del rows

    async def get(  # NOSONAR(S7503) — the awaited embedding surface
        self, *, canonical_id: str, embedding_model_name: str,
    ) -> Embedding | None:
        del canonical_id, embedding_model_name
        return None

    async def get_many(  # NOSONAR(S7503) — the awaited embedding surface
        self, *, canonical_ids: list[str], embedding_model_name: str,
    ) -> dict[str, Embedding]:
        del canonical_ids, embedding_model_name
        return {}

    async def list_for_model(  # NOSONAR(S7503) — the awaited embedding surface
        self, *, embedding_model_name: str,
    ) -> list[Embedding]:
        del embedding_model_name
        return []

    async def delete_for_canonical(  # NOSONAR(S7503) — the awaited embedding surface
        self, *, canonical_id_prefix: str,
    ) -> int:
        del canonical_id_prefix
        return 0

    async def under(  # NOSONAR(S7503) — the awaited embedding surface
        self, *, canonical_id: str, embedding_model_name: str,
    ) -> dict[str, Embedding]:
        del canonical_id, embedding_model_name
        return {}

    async def replace(  # NOSONAR(S7503) — the awaited embedding surface
        self, *, rows: list[Embedding], delete: list[str],
    ) -> None:
        del rows, delete


class SidecarEmbeddingsMixin:
    """Mixin providing the embedding CRUD surface by forwarding to
    ``self._embeddings_store``.

    Both :class:`slayer.storage.sqlite_storage.SQLiteStorage` and
    :class:`slayer.storage.yaml_storage.YAMLStorage` use this mixin so
    the six abstract :class:`~slayer.storage.base.StorageBackend`
    embedding methods (four single-row + two batched) implement once,
    not twice. The mixin assumes the consuming class assigns
    ``self._embeddings_store`` to a :class:`SidecarEmbeddingStore` in
    its ``__init__``.
    """

    _embeddings_store: SidecarEmbeddingStore | NoEmbeddingStore

    async def save_embedding(self, row: Embedding) -> None:
        await self._embeddings_store.save(row)

    async def save_embeddings(self, rows: list[Embedding]) -> None:
        await self._embeddings_store.save_many(list(rows))

    async def get_embedding(
        self, *, canonical_id: str, embedding_model_name: str,
    ) -> Embedding | None:
        return await self._embeddings_store.get(
            canonical_id=canonical_id,
            embedding_model_name=embedding_model_name,
        )

    async def get_embeddings_for_canonical_ids(
        self,
        *,
        canonical_ids: list[str],
        embedding_model_name: str,
    ) -> dict[str, Embedding]:
        return await self._embeddings_store.get_many(
            canonical_ids=list(canonical_ids),
            embedding_model_name=embedding_model_name,
        )

    async def list_embeddings(
        self, *, embedding_model_name: str,
    ) -> list[Embedding]:
        return await self._embeddings_store.list_for_model(
            embedding_model_name=embedding_model_name,
        )

    async def delete_embeddings_for_canonical(
        self, *, canonical_id_prefix: str,
    ) -> int:
        return await self._embeddings_store.delete_for_canonical(
            canonical_id_prefix=canonical_id_prefix,
        )

    async def get_embeddings_under(self, *, canonical_id: str, embedding_model_name: str) -> dict[str, Embedding]:
        return await self._embeddings_store.under(canonical_id=canonical_id, embedding_model_name=embedding_model_name)

    async def replace_embeddings(self, *, rows: list[Embedding], delete: list[str]) -> None:
        await self._embeddings_store.replace(rows=rows, delete=delete)


__all__ = ["SidecarEmbeddingStore", "SidecarEmbeddingsMixin"]
