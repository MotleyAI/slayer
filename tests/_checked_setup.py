"""``checked_setup()``: run a shared (module, session or template) build under the render/reparse/one-relation laws."""

from __future__ import annotations

import contextlib
from collections.abc import Generator, Sequence
from types import ModuleType

import pytest

from slayer.embeddings import client as embedding_client
from tests import _emitted_reparse_law as reparse_law
from tests import _one_relation_law as one_relation_law
from tests import _statement_render_law as render_law

VALIDATORS = ("SLAYER_VALIDATE_SCOPES", "SLAYER_VALIDATE_ZONED_READS")
LAWS = (render_law, reparse_law, one_relation_law)
RECORDING = (reparse_law, one_relation_law)


def _collect(owned: Sequence[ModuleType]) -> list[str]:
    return [found for law in RECORDING if law in owned for found in law.take_violations()]


@contextlib.contextmanager
def checked_setup() -> Generator[None]:
    """Embedding channel off, validators on, and the laws armed for the block.

    Laws a test already armed stay that test's own.
    """
    found: list[str] = []
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(embedding_client, "is_available", lambda: False)
        for name in VALIDATORS:
            mp.setenv(name, "1")
        owned = [law for law in LAWS if not law.armed()]
        if not owned:
            yield
            return
        for law in LAWS:
            law.install(mp)
        _collect(owned)
        for law in owned:
            law.arm()
        try:
            yield
        finally:
            for law in owned:
                law.disarm()
            found = _collect(owned)
    if found:
        pytest.fail("\n\n".join(found), pytrace=False)
