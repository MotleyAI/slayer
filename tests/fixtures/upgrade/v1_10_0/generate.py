"""Regenerate the 1.10.0 upgrade corpus (the 1.8.2 corpus's content) with the 1.10.0 release, from PyPI (not in CI).

    uv venv /tmp/v1100 && uv pip install --python /tmp/v1100 motley-slayer==1.10.0 duckdb==1.5.2 pydantic==2.13.1 sqlglot==30.17.0
    /tmp/v1100/bin/python tests/fixtures/upgrade/v1_10_0/generate.py

The datasets, memories and queries are ``tests/fixtures/upgrade/release_1x.py``'s.
"""

import runpy
from pathlib import Path

HERE = Path(__file__).resolve().parent

if __name__ == "__main__":
    runpy.run_path(str(HERE.parent / "release_1x.py"))["main"](release="1.10.0", out=HERE)
