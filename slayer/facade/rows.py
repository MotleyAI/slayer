"""``RowBatch`` — the facade-neutral, pyarrow-free result shape.

Probe queries, INFORMATION_SCHEMA, and pg_catalog all produce a small canned
result set. Instead of building a ``pyarrow.Table`` (which would force a
pyarrow dependency on the Postgres facade), they return a ``RowBatch``:
a typed column list plus a list of row dicts. Each facade renders it into its
own wire format — the Flight facade wraps it into a ``pyarrow.Table`` at the
edge; the Postgres facade walks it into ``RowDescription`` + ``DataRow``
messages.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType


class FacadeColumn(BaseModel):
    """A result column; an ``Array`` one a catalog answers names its ``element`` type, and goes out as a typed array.
    ``pg_type`` is the Postgres type of a catalog relation's column read as is, which the Postgres wire reports."""

    name: str
    type: DataType
    element: DataType | None = None
    pg_type: str | None = None


class RowBatch(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    columns: list[FacadeColumn]
    rows: list[dict[str, Any]]
