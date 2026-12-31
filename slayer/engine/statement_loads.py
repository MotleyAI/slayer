"""One store ``load_datasets`` per ``(backend, data_source, exclude)`` per statement."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Optional

from slayer.core.statement_memo import recall, remember

if TYPE_CHECKING:
    from slayer.storage.base import StorageBackend

__all__ = ["statement_load"]


async def statement_load(*, storage: "StorageBackend", data_source: Optional[str] = None,
                         exclude: Optional[str] = None) -> Any:
    """``storage.load_datasets``, its ``(loaded, failures)`` remembered for the statement; each read gets fresh lists."""
    key = ("load_datasets", id(storage), data_source, exclude)
    hit = recall(key)
    if hit is None:
        loaded, failures = await storage.load_datasets(data_source=data_source, exclude=exclude)
        hit = (remember(key=key, value=(list(loaded), list(failures)), holds=(storage,)),)
    loaded, failures = hit[0]
    return list(loaded), list(failures)
