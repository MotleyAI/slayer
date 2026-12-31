"""An ``sql``-mode source bound as a query passing no variables binds it."""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel

from slayer.core.models import SlayerDataset
from slayer.core.query import coerce_declared_list_variables, list_valued_variable_names
from slayer.sql.dialects import SqlDialect
from slayer.sql.mode_a_variables import bind_mode_a


class BoundSource(BaseModel):
    """The bound source text, or why it cannot be bound."""

    sql: Optional[str] = None
    reason: Optional[str] = None


def bound_source(dataset: SlayerDataset, *, dialect: SqlDialect) -> BoundSource:
    """``dataset``'s source bound under its own ``query_variables`` only; a dataset with a source origin unbound."""
    source = dataset.source_query(dialect)
    if source is None:
        return BoundSource(reason=f"Dataset {dataset.name!r} has no SQL source.")
    if dataset.source_dataset_origin is not None:
        return BoundSource(sql=source)
    variables = coerce_declared_list_variables(variables=dict(dataset.query_variables or {}),
                                               list_valued=list_valued_variable_names(dataset))
    try:
        return BoundSource(sql=bind_mode_a(text=source, variables=variables, dialect=dialect,
                                           field=f"Dataset {dataset.name!r} source"))
    except ValueError as exc:
        return BoundSource(reason=str(exc))
