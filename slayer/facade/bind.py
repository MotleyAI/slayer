"""Whether a server's bind address is loopback, read without any name lookup."""

from __future__ import annotations

import ipaddress

_LOOPBACK_NETWORKS = (
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("::1/128"),
)


def is_loopback(host: str) -> bool:
    """``localhost`` in any case, an address in 127.0.0.0/8, or ``::1`` bracketed or not; host names never resolve."""
    if host.lower() == "localhost":
        return True
    literal = host[1:-1] if host.startswith("[") and host.endswith("]") else host
    try:
        ip = ipaddress.ip_address(literal)
    except ValueError:
        return False
    return any(ip in net for net in _LOOPBACK_NETWORKS)
