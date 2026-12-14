# Copyright (c) 2024-2026 Elias Bachaalany
# SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
"""Prepare-only SQL statement access inspection."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Final

import apsw

if TYPE_CHECKING:
    from collections.abc import Callable


class StatementAccessKind(StrEnum):
    """High-level category of a SQLite authorizer action."""

    READ = "read"
    INSERT = "insert"
    UPDATE = "update"
    DELETE = "delete"
    FUNCTION = "function"
    SCHEMA = "schema"
    CONTROL = "control"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class StatementAccess:
    """One resolved authorizer event observed during statement preparation."""

    kind: StatementAccessKind = StatementAccessKind.UNKNOWN
    sqlite_action: int = 0
    schema: str = ""
    object: str = ""
    column: str = ""
    argument: str = ""
    origin: str = ""


@dataclass(frozen=True, slots=True)
class StatementTablePermission:
    """Allowed access verbs for one ``(schema, table)`` pair."""

    table: str
    schema: str = "main"
    read: bool = True
    insert: bool = False
    update: bool = False
    delete: bool = False


@dataclass(frozen=True, slots=True)
class StatementAccessPolicy:
    """Explicit allowlist enforced during prepare-only statement inspection.

    An empty policy permits no table or function access. Schema, control, and
    unknown actions are always denied.
    """

    tables: tuple[StatementTablePermission, ...] = ()
    functions: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class StatementInspectionOptions:
    """Controls and bounds for :meth:`Connection.inspect_statement`."""

    policy: StatementAccessPolicy | None = None
    max_sql_bytes: int = 65536
    max_events: int = 256
    max_text_bytes: int = 65536
    timeout_ms: int = 1000
    should_cancel: Callable[[], bool] | None = None


@dataclass(frozen=True, slots=True)
class StatementInspection:
    """Result of prepare-only statement inspection.

    Only ``complete == True`` is a proof; partial traces on denial, error,
    interruption, or exhausted bounds must never authorize execution.
    """

    complete: bool = False
    readonly: bool = False
    accesses: tuple[StatementAccess, ...] = ()
    error: str = ""


_SCHEMA_ACTIONS: Final = frozenset(
    {
        apsw.SQLITE_CREATE_INDEX,
        apsw.SQLITE_CREATE_TABLE,
        apsw.SQLITE_CREATE_TEMP_INDEX,
        apsw.SQLITE_CREATE_TEMP_TABLE,
        apsw.SQLITE_CREATE_TEMP_TRIGGER,
        apsw.SQLITE_CREATE_TEMP_VIEW,
        apsw.SQLITE_CREATE_TRIGGER,
        apsw.SQLITE_CREATE_VIEW,
        apsw.SQLITE_DROP_INDEX,
        apsw.SQLITE_DROP_TABLE,
        apsw.SQLITE_DROP_TEMP_INDEX,
        apsw.SQLITE_DROP_TEMP_TABLE,
        apsw.SQLITE_DROP_TEMP_TRIGGER,
        apsw.SQLITE_DROP_TEMP_VIEW,
        apsw.SQLITE_DROP_TRIGGER,
        apsw.SQLITE_DROP_VIEW,
        apsw.SQLITE_REINDEX,
        apsw.SQLITE_ANALYZE,
        apsw.SQLITE_CREATE_VTABLE,
        apsw.SQLITE_DROP_VTABLE,
    }
)
_CONTROL_ACTIONS: Final = frozenset(
    {
        apsw.SQLITE_PRAGMA,
        apsw.SQLITE_TRANSACTION,
        apsw.SQLITE_ATTACH,
        apsw.SQLITE_DETACH,
        apsw.SQLITE_SAVEPOINT,
    }
)


_ASCII_LOWER_TABLE: Final = str.maketrans(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ",
    "abcdefghijklmnopqrstuvwxyz",
)


def _ascii_lower(text: str) -> str:
    return text.translate(_ASCII_LOWER_TABLE)


class _StatementInspectionCapture:
    """Bounded authorizer observer active for one prepare-only inspection."""

    def __init__(self, options: StatementInspectionOptions) -> None:
        """Create a capture bound to ``options``."""
        self.options = options
        self.accesses: list[StatementAccess] = []
        self.text_bytes = 0
        self.failure: str | None = None

    def _allowed(self, access: StatementAccess) -> bool:
        policy = self.options.policy
        if policy is None:
            return access.kind != StatementAccessKind.UNKNOWN
        if access.kind == StatementAccessKind.FUNCTION:
            target = _ascii_lower(access.object)
            return any(_ascii_lower(name) == target for name in policy.functions)
        schema_l = _ascii_lower(access.schema)
        obj_l = _ascii_lower(access.object)
        for table in policy.tables:
            if _ascii_lower(table.schema) != schema_l or _ascii_lower(table.table) != obj_l:
                continue
            verb_allowed = {
                StatementAccessKind.READ: table.read,
                StatementAccessKind.INSERT: table.insert,
                StatementAccessKind.UPDATE: table.update,
                StatementAccessKind.DELETE: table.delete,
            }.get(access.kind, False)
            if verb_allowed:
                return True
        return False

    def authorize(  # noqa: C901, PLR0912
        self,
        action: int,
        a1: str | None,
        a2: str | None,
        schema: str | None,
        origin: str | None,
    ) -> int:
        """Observe and optionally enforce policy for one SQLite authorizer event."""
        if self.failure is not None:
            return apsw.SQLITE_DENY
        if action in {apsw.SQLITE_SELECT, apsw.SQLITE_RECURSIVE}:
            return apsw.SQLITE_OK

        kind = StatementAccessKind.UNKNOWN
        obj = a1
        column: str | None = None
        argument: str | None = None

        if action == apsw.SQLITE_READ:
            kind = StatementAccessKind.READ
            column = a2
        elif action == apsw.SQLITE_INSERT:
            kind = StatementAccessKind.INSERT
        elif action == apsw.SQLITE_UPDATE:
            kind = StatementAccessKind.UPDATE
            column = a2
        elif action == apsw.SQLITE_DELETE:
            kind = StatementAccessKind.DELETE
        elif action == apsw.SQLITE_FUNCTION:
            kind = StatementAccessKind.FUNCTION
            obj = a2
        elif action in _SCHEMA_ACTIONS:
            kind = StatementAccessKind.SCHEMA
            argument = a2
        elif action == apsw.SQLITE_ALTER_TABLE:
            kind = StatementAccessKind.SCHEMA
            schema = a1
            obj = a2
        elif action in _CONTROL_ACTIONS:
            kind = StatementAccessKind.CONTROL
            if action not in {apsw.SQLITE_TRANSACTION, apsw.SQLITE_SAVEPOINT}:
                obj = None
        else:
            obj = None

        if len(self.accesses) >= self.options.max_events:
            self.failure = "limit"
            return apsw.SQLITE_DENY

        schema_s = schema or ""
        obj_s = obj or ""
        col_s = column or ""
        arg_s = argument or ""
        origin_s = origin or ""

        remaining = self.options.max_text_bytes - self.text_bytes
        for text in (schema_s, obj_s, col_s, arg_s, origin_s):
            size = len(text.encode("utf-8"))
            if size > remaining:
                self.failure = "limit"
                return apsw.SQLITE_DENY
            remaining -= size
        self.text_bytes = self.options.max_text_bytes - remaining

        access = StatementAccess(
            kind=kind,
            sqlite_action=action,
            schema=schema_s,
            object=obj_s,
            column=col_s,
            argument=arg_s,
            origin=origin_s,
        )
        self.accesses.append(access)
        if action == apsw.SQLITE_PRAGMA or not self._allowed(access):
            self.failure = "unknown" if kind == StatementAccessKind.UNKNOWN else "denied"
            return apsw.SQLITE_DENY
        return apsw.SQLITE_OK


def _preflight_sql_limits(sql: str, options: StatementInspectionOptions) -> str | None:  # pyright: ignore[reportUnusedFunction]
    """Validate SQL byte length and timeout bounds before preparing."""
    encoded_size = len(sql.encode("utf-8", errors="surrogatepass"))
    if encoded_size > options.max_sql_bytes or encoded_size > (2**31 - 1):
        return "Statement inspection SQL byte limit exceeded"
    if options.timeout_ms < 0:
        return "Invalid inspection timeout"
    return None


def _finalize_inspection(  # pyright: ignore[reportUnusedFunction]
    *,
    capture: _StatementInspectionCapture,
    readonly: bool,
    prepared_count: int,
    prepare_error: str | None,
    cancelled_error: str | None,
) -> StatementInspection:
    """Build the terminal :class:`StatementInspection` from prepare-time capture."""
    accesses = tuple(capture.accesses)
    classified_write = any(
        access.kind
        in {
            StatementAccessKind.INSERT,
            StatementAccessKind.UPDATE,
            StatementAccessKind.DELETE,
            StatementAccessKind.SCHEMA,
            StatementAccessKind.CONTROL,
        }
        for access in accesses
    )
    error_message: str | None = None
    if cancelled_error is not None:
        error_message = cancelled_error
    elif capture.failure == "limit":
        error_message = "Statement inspection event/text limit exceeded"
    elif capture.failure == "denied":
        error_message = "Statement inspection access denied"
    elif capture.failure == "unknown":
        error_message = "Unknown statement inspection action"
    elif prepare_error is not None:
        error_message = prepare_error
    elif prepared_count != 1:
        error_message = "Statement inspection did not prepare one complete statement"
    elif not readonly and not classified_write:
        error_message = "Unclassified non-readonly statement"
    if error_message is not None:
        return StatementInspection(
            complete=False,
            readonly=readonly,
            accesses=accesses,
            error=error_message,
        )
    return StatementInspection(
        complete=True,
        readonly=readonly,
        accesses=accesses,
        error="",
    )
