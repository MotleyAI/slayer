"""How an item of a query rewritten from a concept query was written: its text, and how the relations, hops and
columns it reads are written there (``ontologies/concept-queries`` › A concept query behaves as a query over datasets
named like the concepts). Result naming reads these spellings, never a concept."""

from __future__ import annotations

from typing import Dict, Tuple

from pydantic import BaseModel, ConfigDict

#: A column read along a route: its relation, the hops from it, and the column.
ColumnPlace = Tuple[str, Tuple[str, ...], str]


class WrittenSpellings(BaseModel):
    """One rewritten query's spellings: each relation it reads as the name it stands for, each run of hops as the
    relationship it walks, each column read along a route as its member, and each expression a written reference
    executes as."""

    model_config = ConfigDict(frozen=True)

    relations: Dict[str, str] = {}
    hops: Dict[Tuple[str, ...], str] = {}
    columns: Dict[ColumnPlace, ColumnPlace] = {}
    expressions: Dict[str, Tuple[str, ...]] = {}


class Written(BaseModel):
    """An unaliased item's text as written, its routes spelled canonically, and its query's spellings."""

    model_config = ConfigDict(frozen=True)

    text: str
    spellings: WrittenSpellings
