"""Help topic embeddings, cached per machine under ``$XDG_CACHE_HOME/slayer/`` and never in a store."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
from collections.abc import Sequence
from pathlib import Path

from slayer.embeddings import client as embedding_client

_log = logging.getLogger(__name__)

_FILE_PREFIX = "help-embeddings-"
_KEY_CHARS = 16
#: ``(embedding model, text hash) → vector``, filled from the disk cache or by embedding.
_memory: dict[tuple[str, str], list[float]] = {}


def clear_memory_cache() -> None:
    """Forget every vector held in memory; the disk cache is untouched."""
    _memory.clear()


def cache_dir() -> Path:
    """The per-user cache directory: ``$XDG_CACHE_HOME/slayer``, else ``~/.cache/slayer``."""
    root = os.environ.get("XDG_CACHE_HOME", "").strip()
    return (Path(root) if root else Path.home() / ".cache") / "slayer"


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _cache_file(embedding_model: str) -> Path:
    return cache_dir() / f"{_FILE_PREFIX}{_sha256(embedding_model)[:_KEY_CHARS]}.json"


def _read_disk(embedding_model: str) -> dict[str, list[float]]:
    try:
        stored = json.loads(_cache_file(embedding_model).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    vectors = (stored.get("vectors") if isinstance(stored, dict) and stored.get("embedding_model") == embedding_model
               else None)
    return {k: v for k, v in vectors.items() if isinstance(v, list)} if isinstance(vectors, dict) else {}


def _write_disk(embedding_model: str, vectors: dict[str, list[float]]) -> None:
    """Merge ``vectors`` into the embedding model's cache file, atomically; an unwritable directory is skipped."""
    path = _cache_file(embedding_model)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        merged = {**_read_disk(embedding_model), **vectors}
        fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=path.name, suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump({"embedding_model": embedding_model, "vectors": merged}, handle)
            os.replace(tmp, path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise
    except OSError as exc:
        _log.debug("help embeddings cache not written (%s): %s", path, exc)


async def help_vectors(items: Sequence[tuple[str, str]], *, embedding_model: str, writable: bool,
                       dimension: int) -> tuple[dict[str, list[float]], list[str]]:
    """Each ``(id, text)``'s vector under ``embedding_model``, embedding in one batch the missing ones and the cached
    ones not of length ``dimension``; and warnings."""
    hashes = {item_id: _sha256(text) for item_id, text in items}

    def cached(h: str) -> bool:
        return len(_memory.get((embedding_model, h), ())) == dimension

    if not all(cached(h) for h in hashes.values()):
        _memory.update(((embedding_model, h), v) for h, v in _read_disk(embedding_model).items()
                       if h in hashes.values() and len(v) == dimension)
    missing = [(item_id, text) for item_id, text in items if not cached(hashes[item_id])]
    warnings: list[str] = []
    if missing:
        vectors = await embedding_client.embed_batch([text for _, text in missing], model=embedding_model)
        fresh = {hashes[item_id]: v for (item_id, _), v in zip(missing, vectors, strict=True) if v is not None}
        _memory.update(((embedding_model, h), v) for h, v in fresh.items())
        if len(fresh) < len(missing):
            warnings.append("embedding channel skipped some help topics: their embedding failed.")
        if fresh and writable:
            _write_disk(embedding_model, fresh)
    return {i: _memory[(embedding_model, h)] for i, h in hashes.items() if cached(h)}, warnings
