"""Regenerate the 1.8.2 list-column upgrade corpus with the 1.8.2 release, from PyPI (not in CI).

    uv venv /tmp/v182 && uv pip install --python /tmp/v182 motley-slayer==1.8.2 duckdb==1.5.2
    /tmp/v182/bin/python tests/fixtures/upgrade/v1_8_2/generate.py

The datasets, memories and queries are ``tests/fixtures/upgrade/release_1x.py``'s.
"""

import runpy
from pathlib import Path

HERE = Path(__file__).resolve().parent

if __name__ == "__main__":
    runpy.run_path(str(HERE.parent / "release_1x.py"))["main"](release="1.8.2", out=HERE)
