"""Directories shared by every xdist worker of one run."""

from __future__ import annotations

from pathlib import Path

import pytest


def run_wide_dir(tmp_path_factory: pytest.TempPathFactory, worker_id: str, name: str) -> Path:
    """A dir shared by every xdist worker of this run; guard writes with ``FileLock(f"{dir}.lock")``."""
    if worker_id == "master":
        return tmp_path_factory.mktemp(name)
    root = tmp_path_factory.getbasetemp().parent / name
    root.mkdir(exist_ok=True)
    return root
