"""A datasource stored before Ossie split the display label from ``label``: each field's ``label`` without a
``display_name`` is copied into ``display_name`` (the ``label`` kept), in memory on every load until a write persists
it and stamps the datasource config.

Pure: the storage gates it on the stored config version and applies the planned write."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from slayer.storage.stored_layout import Folder, FolderWrite, applied, classify, parsed_shared, rewritten

__all__ = ["LABEL_COPY_VERSION", "copied_document", "label_copy_write", "with_copied_labels"]

#: The first datasource config version whose documents' ``label`` is Ossie's categorization only.
LABEL_COPY_VERSION = 5


def _copied_field(field: Any) -> Any:
    if isinstance(field, dict) and field.get("label") is not None and field.get("display_name") is None:
        return {**field, "display_name": field["label"]}
    return field


def _copied_dataset(dataset: Any) -> Any:
    fields = dataset.get("fields") if isinstance(dataset, dict) else None
    if not isinstance(fields, list):
        return dataset
    copied = [_copied_field(f) for f in fields]
    return dataset if all(a is b for a, b in zip(copied, fields)) else {**dataset, "fields": copied}


def copied_document(document: Any) -> Any:
    """A model document (its datasets inline or resolved) with every field label copied; ``document`` itself when
    none is."""
    datasets = document.get("datasets") if isinstance(document, dict) else None
    if not isinstance(datasets, list):
        return document
    copied = [_copied_dataset(d) for d in datasets]
    return document if all(a is b for a, b in zip(copied, datasets)) else {**document, "datasets": copied}


def label_copy_write(folder: Folder) -> FolderWrite:
    """The write persisting the copy in every document of ``folder``; each text keeps its comments and formatting."""
    layout = classify(folder)
    write = FolderWrite()
    for file in sorted(folder.texts):
        held, reasons = parsed_shared(folder.texts[file])
        if reasons or not isinstance(held, dict):
            continue
        if file in layout.datasets:
            wanted = {**held, "dataset": _copied_dataset(held.get("dataset"))}
            target = write.writes
        elif file in layout.models.values():
            wanted = copied_document(held)
            target = write.model_writes
        else:
            continue
        if wanted != held:
            target[file] = rewritten(folder.texts[file], held=held, wanted=wanted)
    return write


def with_copied_labels(plan: Callable[[Folder], FolderWrite], *,
                       datasource: dict[str, Any]) -> Callable[[Folder], FolderWrite]:
    """``plan`` run on the folder as the copy leaves it, the copy's own writes merged before its, and the datasource's
    config ``datasource`` (stamped) written last, in the same write."""

    def planned(folder: Folder) -> FolderWrite:
        copy = label_copy_write(folder)
        write = plan(applied(folder, copy))
        gone = set(write.deletes)
        return FolderWrite(
            writes={**{f: t for f, t in copy.writes.items() if f not in gone and f not in write.model_writes},
                    **write.writes},
            model_writes={**{f: t for f, t in copy.model_writes.items() if f not in gone and f not in write.writes},
                          **write.model_writes},
            deletes=write.deletes, retired=write.retired, datasource=datasource)

    return planned
