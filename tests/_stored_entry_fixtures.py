"""Hand-written ``SLAYER`` entries as 2.x fingerprinted them, and hand edits of stored documents."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from slayer.core.ossie_expression import OSIExpression
from slayer.sql.ossie_dialects import expression_digest
from slayer.storage.sqlite_conn import transaction
from tests._stored_format_fixtures import DS, folder, sqlite_path


def fingerprint_v1(data: dict[str, Any], *, ossie: Any) -> str:
    """Fingerprint version 1, as 2.x wrote it: over the payload as written, its fingerprint left out."""
    content = {k: v for k, v in data.items() if k != "fingerprint"}
    blob = json.dumps({"v": 1, "ossie": ossie, "content": content}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def field_entry(data: dict[str, Any], *, core_expression: dict[str, Any]) -> dict[str, Any]:
    """A field's ``SLAYER`` entry holding ``data``, fingerprinted (version 1) against ``core_expression``."""
    ossie = expression_digest(OSIExpression.model_validate(core_expression))
    return {"vendor_name": "SLAYER", "data": {**data, "fingerprint": fingerprint_v1(data, ossie=ossie)}}


def relationship_entry(data: dict[str, Any], *, relationship: dict[str, Any]) -> dict[str, Any]:
    """A core relationship's ``SLAYER`` entry holding ``data``, fingerprinted (version 1) against ``relationship``."""
    ossie = [relationship["from"], relationship["to"], relationship["from_columns"], relationship["to_columns"],
             relationship.get("cardinality") or "ManyToOne"]
    return {"vendor_name": "SLAYER", "data": {**data, "fingerprint": fingerprint_v1(data, ossie=ossie)}}


def write_text(kind: str, base: Path, *, file: str, text: str, data_source: str = DS) -> None:
    """A hand edit of stored document ``file`` of the store ``make_storage(kind, base)``."""
    if kind == "yaml":
        (folder(base, data_source=data_source) / file).write_text(text, encoding="utf-8")
        return
    with transaction(str(sqlite_path(base))) as cur:
        cur.execute("UPDATE documents SET text = ? WHERE data_source = ? AND file_name = ?",
                    (text, data_source, file))
