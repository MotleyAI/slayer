"""Bearer-token auth for the Flight SQL facade, and the per-call conformance header.

* :class:`BearerTokenMiddlewareFactory` — pyarrow Flight server
  middleware that validates the ``authorization`` gRPC metadata
  header on every RPC.
* :class:`ConformanceMiddlewareFactory` — reads the ``x-slayer-conformance``
  header of a call, for the server to read its statements under.
* :func:`validate_bind_address` — startup-time check that refuses
  to bind a non-loopback address without a configured token.
"""

from __future__ import annotations

import hmac
import ipaddress
import logging

import pyarrow.flight as fl

from slayer.facade.statements import CONFORMANCE_HEADER

logger = logging.getLogger(__name__)


_LOOPBACK_NETWORKS = (
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("::1/128"),
)


def _is_loopback(host: str) -> bool:
    """Return True iff ``host`` is a loopback literal (127.0.0.0/8 or ::1).

    Hostnames like ``localhost`` resolve to loopback on every reasonable
    system but we don't perform DNS at startup; instead we accept
    ``localhost`` as a sentinel.
    """
    if host == "localhost":
        return True
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return False
    for net in _LOOPBACK_NETWORKS:
        if ip in net:
            return True
    return False


def validate_bind_address(*, host: str, token: str | None) -> None:
    """Raise ``ValueError`` if the server is about to bind a non-loopback
    address without a configured token (§4.3 / §7.1).
    """
    if token:
        return
    if _is_loopback(host):
        return
    raise ValueError(
        f"--token or $SLAYER_FLIGHT_TOKEN is required when binding to a "
        f"non-loopback address (host={host!r})"
    )


def validate_tls_pair(*, cert: str | None, key: str | None) -> None:
    """TLS cert/key must be supplied together or not at all (§4.4)."""
    if (cert is None) != (key is None):
        raise ValueError(
            "Both --tls-cert and --tls-key are required to enable TLS; "
            "providing only one is an error."
        )


def _header(headers: dict, name: str) -> str | None:
    """Header ``name`` of a call, its key matched in any letter case; ``None`` when absent."""
    for key, value in (headers or {}).items():
        if (key if isinstance(key, str) else key.decode()).lower() != name:
            continue
        first = value[0] if isinstance(value, list) and value else value
        if isinstance(first, (bytes, bytearray)):
            return first.decode("utf-8", errors="replace")
        return first if isinstance(first, str) else None
    return None


class _BearerTokenMiddleware(fl.ServerMiddleware):
    """No-op once-per-call middleware; auth check happened in the factory."""

    def sending_headers(self) -> dict:
        return {}


class ConformanceMiddleware(fl.ServerMiddleware):  # pyright: ignore[reportPrivateImportUsage]
    """Holds the conformance a call's header asks for (``None`` when it sends none), as written."""

    def __init__(self, *, conformance: str | None) -> None:
        self.conformance = conformance

    def sending_headers(self) -> dict:
        return {}


class ConformanceMiddlewareFactory(fl.ServerMiddlewareFactory):
    """Reads the ``x-slayer-conformance`` header of every call."""

    def start_call(self, info: fl.CallInfo, headers: dict) -> fl.ServerMiddleware | None:  # pyright: ignore[reportPrivateImportUsage]
        return ConformanceMiddleware(conformance=_header(headers, CONFORMANCE_HEADER))


class BearerTokenMiddlewareFactory(fl.ServerMiddlewareFactory):  # pyright: ignore[reportPrivateImportUsage]
    """Validate ``Authorization: Bearer <token>`` on every incoming RPC.

    Construct with the configured token (or ``None`` for no-auth mode).
    When no token is configured, every incoming RPC is accepted
    unauthenticated. The defence against non-loopback exposure is the
    startup-time :func:`validate_bind_address` check — pyarrow's
    ``ServerMiddlewareFactory.start_call(info, headers)`` does not
    expose the remote peer address (``CallInfo`` only carries
    ``method``), so middleware-level peer enforcement is not feasible
    at ``start_call`` time. (``ServerCallContext.peer()`` *is*
    available in per-RPC handlers like ``do_get``/``do_action``, so a
    handler-layer recheck would be possible if we ever want one.)
    """

    def __init__(self, *, token: str | None) -> None:
        self._expected = token

    def start_call(
        self, info: fl.CallInfo, headers: dict
    ) -> fl.ServerMiddleware | None:
        auth_raw = _header(headers, "authorization")
        provided: str | None = None
        if isinstance(auth_raw, str) and auth_raw.lower().startswith("bearer "):
            provided = auth_raw[len("Bearer "):].strip()

        if self._expected is None:
            # No-auth mode. Server startup already rejected non-loopback
            # binds via validate_bind_address; pyarrow CallInfo does not
            # expose the peer address at this layer, so we cannot recheck.
            return _BearerTokenMiddleware()

        if provided is None:
            raise fl.FlightUnauthenticatedError("Missing bearer token")
        if not hmac.compare_digest(provided, self._expected):
            raise fl.FlightUnauthenticatedError("invalid bearer token")

        return _BearerTokenMiddleware()
