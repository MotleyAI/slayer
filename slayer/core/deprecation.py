"""The one door for code scheduled for removal: a call to ``warn_deprecated``, ``raise_moved``, ``deprecated_input``,
``deprecated_spelling``, ``deprecated_stored_upgrade`` or ``scheduled_notice`` is the tag.

``tests/test_law_removal_tripwire.py`` scans for these calls and fails once the package's
major version reaches a call's ``removal``.
"""

from __future__ import annotations

import contextlib
import dis
import functools
import os
import sys
import warnings
from collections.abc import Generator, Iterable
from contextvars import ContextVar
from typing import Any, NoReturn

import pydantic

from slayer.core import warnings as payloads  # a module reference: warnings reaches this module through vocabulary

# Frames under these directories are never the caller a warning names.
_INTERNAL_DIRS = (
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))) + os.sep,
    os.path.abspath(pydantic.__path__[0]) + os.sep,
)


def warn_deprecated(message: str, *, removal: str, stacklevel: int = 2) -> None:
    """Emit ``message`` as a ``FutureWarning`` (shown outside ``__main__``, unlike ``DeprecationWarning``).

    ``removal`` is the version dropping the deprecated form, as a string literal; ``stacklevel``
    counts from the caller, as in ``warnings.warn``.
    """
    del removal  # read statically by the tripwire
    warnings.warn(message, SlayerFutureWarning, stacklevel=stacklevel + 1)


class SlayerFutureWarning(FutureWarning):
    """A SLayer deprecation without a payload."""


class DeprecationFutureWarning(FutureWarning):
    """Carrier ``FutureWarning`` for a deprecation payload — one wording on both channels."""

    def __init__(self, payload: payloads.SlayerWarning) -> None:
        super().__init__(payload)
        self.payload = payload

    def __str__(self) -> str:
        return self.payload.human_message()


class DeprecatedInputFutureWarning(DeprecationFutureWarning):
    """Carrier for a ``DeprecatedInputWarning``."""

    payload: payloads.DeprecatedInputWarning

    def __init__(self, payload: payloads.DeprecatedInputWarning) -> None:
        super().__init__(payload)


class DeprecatedSpellingFutureWarning(DeprecationFutureWarning):
    """Carrier for a ``DeprecatedSpellingWarning``."""

    payload: payloads.DeprecatedSpellingWarning

    def __init__(self, payload: payloads.DeprecatedSpellingWarning) -> None:
        super().__init__(payload)


@functools.cache
def stored_upgrade_deprecation() -> type[payloads.SlayerStoredUpgradeNeededWarning]:
    """``StoredUpgradeFutureWarning``, the carrier of a pre-2.0 stored document's upgrade warning: still that warning,
    and a ``FutureWarning``. Built at first use, as ``payloads`` is still initialising when this module loads."""
    return type("StoredUpgradeFutureWarning", (payloads.SlayerStoredUpgradeNeededWarning, DeprecationFutureWarning),
                {"__module__": __name__, "__doc__": "Carrier for a pre-2.0 ``StoredUpgradeNeededWarning``."})


def __getattr__(name: str) -> Any:
    """The lazily built ``StoredUpgradeFutureWarning`` (so a pickled one resolves)."""
    if name == "StoredUpgradeFutureWarning":
        return stored_upgrade_deprecation()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def deprecated_stored_upgrade(payload: payloads.StoredUpgradeNeededWarning, *, removal: str) -> None:
    """Emit ``payload`` as a deprecated upgrade path, dropped in ``removal`` (as in ``warn_deprecated``): one
    ``FutureWarning`` at the first line outside SLayer."""
    carrier = stored_upgrade_deprecation()
    warnings.warn(carrier(payload.model_copy(update={"removal": removal})), stacklevel=outside_stacklevel())


# The texts the innermost ``warnings_on_one_line`` block has shown or let through.
_shown: ContextVar[set[str] | None] = ContextVar("slayer_shown_deprecations", default=None)


def outside_stacklevel() -> int:
    """``stacklevel``, counted from this function's caller, of the first frame outside SLayer and pydantic."""
    frame = sys._getframe(1)
    level = 1
    while frame.f_back is not None and os.path.abspath(frame.f_code.co_filename).startswith(_INTERNAL_DIRS):
        frame = frame.f_back
        level += 1
    return level


def deprecated_input(old: str, new: str, *, removal: str, emit: bool = True) -> payloads.DeprecatedInputWarning:
    """Report converting the input form ``old`` to ``new``: one ``FutureWarning`` at the first line outside SLayer
    that supplied it (none when ``emit`` is off), and the payload. ``removal`` as in ``warn_deprecated``."""
    payload = payloads.DeprecatedInputWarning(old=old, new=new, removal=removal)
    if emit:
        warnings.warn(DeprecatedInputFutureWarning(payload), stacklevel=outside_stacklevel())
    return payload


def deprecated_spelling(
    spelling: str, written: str, canonical: str, *, removal: str,
) -> payloads.DeprecatedSpellingWarning:
    """Report reading the Mode-B ``spelling`` (as ``written``) for ``canonical``: one ``FutureWarning`` at the first
    line outside SLayer, and the payload. ``removal`` as in ``warn_deprecated``."""
    payload = payloads.DeprecatedSpellingWarning(
        spelling=spelling, written=written, canonical=canonical, removal=removal)
    warnings.warn(DeprecatedSpellingFutureWarning(payload), stacklevel=outside_stacklevel())
    return payload


def raise_moved(old: str, new: str, *, removal: str, attribute: bool = False) -> NoReturn:
    """Raise an ``ImportError`` saying ``old`` moved to ``new`` in SLayer 2.0; ``removal`` as in ``warn_deprecated``.
    With ``attribute`` (a module ``__getattr__``), any access but ``from … import`` gets an ``AttributeError``, as
    PEP 562 asks, so ``getattr(module, name, default)`` probes work."""
    del removal  # read statically by the tripwire
    message = f"{old} moved to {new} in SLayer 2.0"
    if attribute and not _imported_from(sys._getframe(2)):
        raise AttributeError(message)
    raise ImportError(message)


def _imported_from(frame: object) -> bool:
    """Whether ``frame`` is executing a ``from … import name``."""
    code, offset = getattr(frame, "f_code", None), getattr(frame, "f_lasti", -1)
    return code is not None and 0 <= offset < len(code.co_code) and dis.opname[code.co_code[offset]] == "IMPORT_FROM"


def scheduled_notice(message: str, *, removal: str) -> str:
    """``message``, an informational notice dropped in ``removal``; it emits nothing, its caller surfaces it."""
    del removal  # read statically by the tripwire
    return message


def _slayer_defined(category: type[Warning]) -> bool:
    return category.__module__ == "slayer" or category.__module__.startswith("slayer.")


def _warning_text(message: Warning | str) -> str:
    """A carrier's payload text, else the warning's own."""
    payload = getattr(message, "payload", None)
    return payload.human_message() if isinstance(payload, payloads.SlayerWarning) else str(message)


@contextlib.contextmanager
def warnings_on_one_line() -> Generator[None]:
    """Within the block, show each SLayer warning once on the current stderr: a deprecation as ``Deprecated: …``,
    any other as ``warning: …``; other libraries' warnings keep Python's form."""
    seen: set[str] = set()
    token = _shown.set(seen)
    try:
        with warnings.catch_warnings():
            shown = warnings.showwarning

            def _show(message, category, filename, lineno, file=None, line=None) -> None:  # noqa: ANN001 — showwarning's signature
                if not _slayer_defined(category):
                    shown(message, category, filename, lineno, file, line)
                elif (text := _warning_text(message)) not in seen:
                    seen.add(text)
                    prefix = "Deprecated" if issubclass(category, FutureWarning) else "warning"
                    print(f"{prefix}: {text}", file=sys.stderr)

            warnings.showwarning = _show
            yield
    finally:
        _shown.reset(token)


@contextlib.contextmanager
def deprecations_ignored() -> Generator[None]:
    """Within the block, emit no ``FutureWarning``: for a command that rewrites the deprecated forms it reads."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        yield


def unshown(items: Iterable[str | payloads.SlayerWarning]) -> list[str]:
    """The texts of ``items`` the enclosing ``warnings_on_one_line`` block has not shown; those returned count as
    shown."""
    seen = _shown.get()
    out: list[str] = []
    for item in items:
        text = item if isinstance(item, str) else item.human_message()
        if seen is None:
            out.append(text)
        elif text not in seen:
            out.append(text)
            seen.add(text)
    return out
