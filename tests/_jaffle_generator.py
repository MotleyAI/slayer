"""A stand-in for jaffle_shop ``generate_data`` that returns the run's shared CSVs."""

from __future__ import annotations

import contextlib
from collections.abc import Generator

import pytest

from slayer.demo import jaffle_shop


class JaffleGeneratorSpy:
    """Stands in for jaffle_shop ``generate_data``: returns the shared CSVs, counts builds."""

    def __init__(self, data_dir: str) -> None:
        self.data_dir = data_dir
        self.calls = 0

    def __call__(self, *args: object, **kwargs: object) -> str:
        self.calls += 1
        return self.data_dir


@contextlib.contextmanager
def fake_jafgen(data_dir: str) -> Generator[JaffleGeneratorSpy]:
    """``generate_data`` returns ``data_dir`` inside the block (for module-scoped builds)."""
    spy = JaffleGeneratorSpy(data_dir)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(jaffle_shop, "generate_data", spy)
        yield spy
