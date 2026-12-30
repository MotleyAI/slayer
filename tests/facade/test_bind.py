"""The one loopback rule every SLayer server's bind check reads.

Spec: cli/commands › slayer serve binds loopback by default.
"""

from __future__ import annotations

import socket
from typing import Any

import pytest

from slayer.facade.bind import is_loopback
from tests.test_cli_serve_binds_loopback import LOOPBACK, WIDER


@pytest.fixture(autouse=True)
def no_lookups(monkeypatch: pytest.MonkeyPatch) -> None:
    """A host name is never looked up."""
    def refuse(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("host name looked up")

    for name in ("getaddrinfo", "gethostbyname", "gethostbyname_ex"):
        monkeypatch.setattr(socket, name, refuse)


@pytest.mark.parametrize("host", LOOPBACK)
def test_loopback_addresses(host: str) -> None:
    assert is_loopback(host) is True


@pytest.mark.parametrize("host", WIDER)
def test_wider_addresses(host: str) -> None:
    assert is_loopback(host) is False
