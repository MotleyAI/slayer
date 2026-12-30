"""Local Oracle containers keep their data files in RAM: each writes ~9 GB otherwise, stalling a slow host disk."""

import os
from typing import Any

_RAM = "/oradata-ram"

#: Moves ``oradata`` (prebuilt database included) to the tmpfs behind a symlink, then starts the image as usual.
_MOVE_TO_RAM = f"""set -e
cp -a /opt/oracle/oradata/* {_RAM}/
rm -rf /opt/oracle/oradata
ln -s {_RAM} /opt/oracle/oradata
exec container-entrypoint.sh"""


def oracle_container_kwargs() -> dict[str, Any]:
    """Extra ``OracleDbContainer`` arguments: none on CI, else data files on a tmpfs."""
    if os.environ.get("CI"):
        return {}
    return {"entrypoint": ["sh", "-c", _MOVE_TO_RAM], "tmpfs": {_RAM: "rw,size=8g,mode=1777"}}
