"""The wheel and sdist built by the publish workflows' command ship the empty PEP 561 marker and the typed classifier."""

from __future__ import annotations

import shutil
import subprocess
import tarfile
import zipfile
from email.parser import HeaderParser
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
MARKER = "slayer/py.typed"


@pytest.fixture(scope="module")
def dist(tmp_path_factory: pytest.TempPathFactory) -> Path:
    poetry = shutil.which("poetry")
    assert poetry, "poetry is not on PATH"
    out = tmp_path_factory.mktemp("dist")
    result = subprocess.run([poetry, "build", "-n", "-o", str(out)], cwd=REPO_ROOT, capture_output=True, text=True,
                            timeout=300, check=False)
    assert result.returncode == 0, result.stdout + result.stderr
    return out


def _one(dist: Path, pattern: str) -> Path:
    found = list(dist.glob(pattern))
    assert len(found) == 1, found
    return found[0]


def test_the_wheel_carries_the_empty_marker(dist: Path) -> None:
    with zipfile.ZipFile(_one(dist, "*.whl")) as zf:
        assert MARKER in zf.namelist()
        assert zf.read(MARKER) == b""


def test_the_sdist_carries_the_empty_marker(dist: Path) -> None:
    sdist = _one(dist, "*.tar.gz")
    top = sdist.name.removesuffix(".tar.gz")
    with tarfile.open(sdist) as tf:
        assert f"{top}/{MARKER}" in tf.getnames()
        member = tf.getmember(f"{top}/{MARKER}")
        assert member.isfile()
        extracted = tf.extractfile(member)
        assert extracted is not None
        assert extracted.read() == b""


def test_the_wheel_metadata_says_the_package_is_typed(dist: Path) -> None:
    with zipfile.ZipFile(_one(dist, "*.whl")) as zf:
        metadata = [n for n in zf.namelist() if n.count("/") == 1 and n.endswith(".dist-info/METADATA")]
        assert len(metadata) == 1, metadata
        headers = HeaderParser().parsestr(zf.read(metadata[0]).decode("utf-8"))
    assert "Typing :: Typed" in (headers.get_all("Classifier") or [])
