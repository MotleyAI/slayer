"""Regenerate the 2.2.0 upgrade corpus with the 2.2.0 release itself, from PyPI (not in CI). Adds datasources with Tier-2 connection fields.

    uv venv /tmp/v2_2_0 && uv pip install --python /tmp/v2_2_0 motley-slayer==2.2.0 duckdb==1.5.2 pydantic==2.13.1 pyparsing==3.3.3 sqlglot==30.17.0
    /tmp/v2_2_0/bin/python tests/fixtures/upgrade/v2_2_0/generate.py

The pins are the release lock's; the datasets, documents and queries are ``tests/fixtures/upgrade/release_2x.py``'s.
"""

import runpy
from pathlib import Path

HERE = Path(__file__).resolve().parent

if __name__ == "__main__":
    runpy.run_path(str(HERE.parent / "release_2x.py"))["main"](release="2.2.0", out=HERE)
