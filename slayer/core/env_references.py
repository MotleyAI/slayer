"""``${NAME}`` environment references in a datasource's stored values."""

from __future__ import annotations

import re

#: One ``${NAME}`` reference; group 1 is the variable's name.
ENV_REFERENCE = re.compile(r"\$\{(\w+)\}")


def holds_reference(value: object) -> bool:
    """Whether ``value`` is text holding a ``${NAME}`` reference."""
    return isinstance(value, str) and ENV_REFERENCE.search(value) is not None


def is_whole_reference(value: object) -> bool:
    """Whether ``value`` is exactly one ``${NAME}`` reference."""
    return isinstance(value, str) and ENV_REFERENCE.fullmatch(value) is not None
