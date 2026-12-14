# Copyright (c) 2024-2026 Elias Bachaalany
# SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
"""Validated provider-owned JSON metadata attached to buffered statement results."""

from __future__ import annotations

import copy
import json
import math
import re
from typing import Final, cast

STATEMENT_EXTENSIONS_MAX_BYTES: Final = 65536
STATEMENT_EXTENSIONS_MAX_NAMESPACES: Final = 16
STATEMENT_EXTENSIONS_MAX_DEPTH: Final = 16
STATEMENT_EXTENSIONS_MAX_NODES: Final = 4096
_MAX_NAME_LENGTH: Final = 128

_NAME_PATTERN: Final = re.compile(r"\A[A-Za-z][A-Za-z0-9_.-]*\.v[1-9][0-9]*\Z")


def is_valid_extension_name(name: str) -> bool:
    """Return whether ``name`` is a valid versioned extension namespace."""
    return 0 < len(name) <= _MAX_NAME_LENGTH and bool(_NAME_PATTERN.fullmatch(name))


def _charge_utf8(text: str, budget: list[int]) -> bool:
    try:
        size = len(text.encode("utf-8", errors="strict"))
    except UnicodeEncodeError:
        return False
    if size > STATEMENT_EXTENSIONS_MAX_BYTES - budget[1]:
        return False
    budget[1] += size
    return True


def _check_mapping_bounded(
    mapping: dict[object, object],
    depth: int,
    budget: list[int],
) -> bool:
    for raw_key, child in mapping.items():
        if not isinstance(raw_key, str) or not _charge_utf8(raw_key, budget):
            return False
        if not _check_bounded(child, depth + 1, budget):
            return False
    return True


def _check_bounded(
    value: object,
    depth: int,
    budget: list[int],
) -> bool:
    """Check depth, node count, UTF-8 byte budget, and strict JSON types."""
    budget[0] += 1
    if depth > STATEMENT_EXTENSIONS_MAX_DEPTH or budget[0] > STATEMENT_EXTENSIONS_MAX_NODES:
        return False
    if value is None or isinstance(value, (bool, int)):
        return True
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, str):
        return _charge_utf8(value, budget)
    if isinstance(value, list):
        return all(
            _check_bounded(child, depth + 1, budget) for child in cast("list[object]", value)
        )
    return isinstance(value, dict) and _check_mapping_bounded(
        cast("dict[object, object]", value),
        depth,
        budget,
    )


def _hashable_json(value: object) -> object:
    """Convert validated JSON structures into a value-consistent hashable key."""
    if isinstance(value, dict):
        typed = cast("dict[str, object]", value)
        return tuple((key, _hashable_json(child)) for key, child in sorted(typed.items()))
    if isinstance(value, list):
        return tuple(_hashable_json(child) for child in cast("list[object]", value))
    return value


def is_bounded_extension_json(value: object, start_depth: int = 1) -> bool:
    """Validate that ``value`` satisfies all extension depth, node, and byte bounds."""
    return _check_bounded(value, start_depth, [0, 0])


class StatementExtensions:
    """Validated provider-owned JSON object metadata for one statement result.

    Enforces versioned namespace names (``*.vN`` with ``N >= 1``), at most 16
    namespaces, 64 KiB of compact UTF-8 JSON, depth 16, 4096 nodes, finite
    numbers, and strict UTF-8 strings. Failed updates leave existing metadata
    unchanged.
    """

    max_bytes: Final = STATEMENT_EXTENSIONS_MAX_BYTES

    def __init__(self) -> None:
        """Create an empty mutable extension store."""
        self._values: dict[str, dict[str, object]] = {}
        self._frozen: dict[str, dict[str, object]] | None = None

    @property
    def is_empty(self) -> bool:
        """Return whether no extension namespaces are stored."""
        return len(self._active()) == 0

    def empty(self) -> bool:
        """Return whether no extension namespaces are stored."""
        return self.is_empty

    @property
    def is_frozen(self) -> bool:
        """Return whether this store holds immutable frozen extensions."""
        return self._frozen is not None

    def _active(self) -> dict[str, dict[str, object]]:
        return self._frozen if self._frozen is not None else self._values

    def value(self) -> dict[str, dict[str, object]]:
        """Return a detached copy of the stored namespace mapping."""
        return copy.deepcopy(self._active())

    def set(self, name: str, value: object) -> None:
        """Insert or replace one versioned namespace transactionally.

        Args:
            name: Versioned namespace (e.g. ``"provider.effects.v1"``).
            value: JSON-compatible dictionary value.

        Raises:
            ValueError: When frozen, invalid, or exceeding limits.
        """
        if self._frozen is not None:
            msg = "frozen statement extensions cannot be changed"
            raise ValueError(msg)
        if not is_valid_extension_name(name) or not isinstance(value, dict):
            msg = "statement extensions require a versioned namespace and object value"
            raise ValueError(msg)
        typed_value = cast("dict[str, object]", value)
        if name not in self._values and len(self._values) >= STATEMENT_EXTENSIONS_MAX_NAMESPACES:
            msg = "statement extensions exceed namespace limit"
            raise ValueError(msg)
        if not is_bounded_extension_json(typed_value, start_depth=2):
            msg = "statement extensions exceed depth/node limits or contain non-JSON values"
            raise ValueError(msg)
        candidate = copy.deepcopy(self._values)
        candidate[name] = copy.deepcopy(typed_value)
        if not is_bounded_extension_json(candidate, start_depth=1):
            msg = "statement extensions exceed size/complexity limit"
            raise ValueError(msg)
        rendered = json.dumps(
            candidate,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
        if len(rendered) > self.max_bytes:
            msg = "statement extensions exceed size/complexity limit"
            raise ValueError(msg)
        self._values = candidate

    def _adopt_frozen(self, frozen: dict[str, dict[str, object]]) -> bool:
        if self._frozen is not None or bool(self._values):
            return False
        self._values = {}
        self._frozen = frozen
        return True

    def __hash__(self) -> int:
        """Hash frozen extensions by value; reject mutable instances."""
        if self._frozen is None:
            msg = "unhashable type: mutable 'StatementExtensions'"
            raise TypeError(msg)
        return hash(_hashable_json(self._frozen))

    def __eq__(self, other: object) -> bool:
        """Compare extension contents by value."""
        if not isinstance(other, StatementExtensions):
            return NotImplemented
        return self._active() == other._active()

    def __repr__(self) -> str:
        """Return a developer representation."""
        return f"StatementExtensions({self._active()!r})"


def _make_empty_frozen_extensions() -> StatementExtensions:
    empty = StatementExtensions()
    empty._adopt_frozen({})  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
    return empty


EMPTY_STATEMENT_EXTENSIONS: Final[StatementExtensions] = _make_empty_frozen_extensions()


def freeze_statement_extensions(extensions: StatementExtensions) -> StatementExtensions:
    """Return an immutable frozen snapshot of a mutable ``StatementExtensions``."""
    if extensions.is_empty:
        return EMPTY_STATEMENT_EXTENSIONS
    snapshot = StatementExtensions()
    snapshot._adopt_frozen(extensions.value())  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
    return snapshot
