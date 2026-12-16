"""``checked_setup()``: run a shared (module, session or template) build under the function-scoped autouse laws."""

from __future__ import annotations

import contextlib
from collections.abc import Generator

import pytest

from slayer.embeddings import client as embedding_client
from slayer.engine.query_engine import SlayerQueryEngine
from tests import _emitted_reparse_law as reparse_law
from tests import _one_relation_law as one_relation_law
from tests import _statement_render_law as render_law

VALIDATORS = ("SLAYER_VALIDATE_SCOPES", "SLAYER_VALIDATE_ZONED_READS")


def _laws_installed() -> bool:
    return getattr(SlayerQueryEngine.execute, reparse_law.GUARD_MARK, None) is not None


@contextlib.contextmanager
def checked_setup() -> Generator[None]:
    """Embedding channel off, validators on, and the render/reparse/one-relation laws installed for the block.

    Inside a test, whose autouse fixtures already installed the laws, they stay the test's own.
    """
    found: list[str] = []
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(embedding_client, "is_available", lambda: False)
        for name in VALIDATORS:
            mp.setenv(name, "1")
        if _laws_installed():
            yield
            return
        render_law.install(mp)
        reparse_law.install(mp)
        one_relation_law.take_violations()
        one_relation_law.install(mp)
        try:
            yield
        finally:
            found = reparse_law.take_violations() + one_relation_law.take_violations()
    if found:
        pytest.fail("\n\n".join(found), pytrace=False)
