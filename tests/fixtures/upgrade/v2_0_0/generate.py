"""Regenerate the 2.0.0 upgrade corpus with the 2.0.0 release itself, from PyPI (not in CI). No ontology: 2.0.0 stores none.

    uv venv /tmp/v2_0_0 && uv pip install --python /tmp/v2_0_0 motley-slayer==2.0.0 duckdb==1.5.2 pydantic==2.13.1 pyparsing==3.3.3 sqlglot==30.17.0
    /tmp/v2_0_0/bin/python tests/fixtures/upgrade/v2_0_0/generate.py

The pins are the release lock's; the datasets, documents and queries are ``tests/fixtures/upgrade/release_2x.py``'s.
"""

import runpy
from pathlib import Path

HERE = Path(__file__).resolve().parent

if __name__ == "__main__":
    runpy.run_path(str(HERE.parent / "release_2x.py"))["main"](release="2.0.0", out=HERE)
