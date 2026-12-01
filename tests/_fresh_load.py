"""Print what a fresh process loads from a store: ``python -m tests._fresh_load <yaml|sqlite> <base> <data source>``."""

from __future__ import annotations

import asyncio
import json
import sys
import warnings
from pathlib import Path

from tests._per_file_fixtures import loaded_state
from tests._stored_format_fixtures import make_storage


def main() -> None:
    kind, base, data_source = sys.argv[1:4]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        state = asyncio.run(loaded_state(make_storage(kind, Path(base)), data_source=data_source))
    print(json.dumps(state, sort_keys=True))


if __name__ == "__main__":
    main()
