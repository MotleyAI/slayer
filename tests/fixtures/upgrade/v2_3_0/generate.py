"""Regenerate the 2.3.0 upgrade corpus with the 2.3.0 release itself, from PyPI (not in CI).

    uv venv /tmp/v2_3_0 && uv pip install --python /tmp/v2_3_0 motley-slayer==2.3.0 duckdb==1.5.2 pydantic==2.13.1 pyparsing==3.3.3 sqlglot==30.17.0
    /tmp/v2_3_0/bin/python tests/fixtures/upgrade/v2_3_0/generate.py

The pins are the release lock's; the datasets, documents and queries are ``tests/fixtures/upgrade/release_2x.py``'s.
"""

import runpy
from pathlib import Path

HERE = Path(__file__).resolve().parent

if __name__ == "__main__":
    runpy.run_path(str(HERE.parent / "release_2x.py"))["main"](release="2.3.0", out=HERE)
