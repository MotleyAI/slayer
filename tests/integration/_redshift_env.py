"""The Redshift CI workgroup's credentials: ``$SLAYER_REDSHIFT_*``, else ``~/.redshift/slayer_ci.env``."""

from __future__ import annotations

import os
import pathlib
from typing import Optional

from pydantic import BaseModel, ConfigDict

ENV_FILE = pathlib.Path("~/.redshift/slayer_ci.env").expanduser()
#: Set by CI when the secrets are present: missing credentials fail instead of skipping.
REQUIRED_ENV = "SLAYER_REDSHIFT_REQUIRED"
_KEYS = ("HOST", "USER", "PASSWORD", "DATABASE", "PORT")


class RedshiftCredentials(BaseModel):
    model_config = ConfigDict(frozen=True)

    host: str
    user: str
    password: str
    database: str = "slayer_ci"
    port: int = 5439

    def fields(self, **extra: object) -> dict[str, object]:
        """A ``redshift`` datasource's typed connection fields."""
        return {"type": "redshift", "host": self.host, "port": self.port, "database": self.database,
                "username": self.user, "password": self.password, **extra}


def required() -> bool:
    return os.environ.get(REQUIRED_ENV) == "1"


def _file_values() -> dict[str, str]:
    if not ENV_FILE.is_file():
        return {}
    pairs = (line.split("=", 1) for line in ENV_FILE.read_text().splitlines() if "=" in line)
    return {k.strip(): v.strip() for k, v in pairs}


def credentials() -> Optional[RedshiftCredentials]:
    """The environment's credentials, else the file's; ``None`` when either lacks host, user or password."""
    for read in (lambda: dict(os.environ), _file_values):  # the file only when the environment lacks them
        source = read()
        values = {k.lower(): source.get(f"SLAYER_REDSHIFT_{k}") for k in _KEYS}
        if values["host"] and values["user"] and values["password"]:
            return RedshiftCredentials.model_validate({k: v for k, v in values.items() if v})
    return None
