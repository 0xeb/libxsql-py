# Copyright (c) 2024-2026 Elias Bachaalany
# SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
"""Experimental pre-allocated local result publication primitive."""

# Collaborating frame/writer/frozen handles intentionally share internal handoff hooks.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import base64
import copy
import json
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, cast

from .statement_extensions import (
    STATEMENT_EXTENSIONS_MAX_BYTES,
    STATEMENT_EXTENSIONS_MAX_NAMESPACES,
    StatementExtensions,
    is_bounded_extension_json,
    is_valid_extension_name,
)

if TYPE_CHECKING:
    from collections.abc import Callable


class PreparedStatus(StrEnum):
    """Status returned by prepared-carrier operations."""

    OK = "ok"
    UNINITIALIZED = "uninitialized"
    INVALID_STATE = "invalid_state"
    INVALID_VALUE = "invalid_value"
    DUPLICATE_NAMESPACE = "duplicate_namespace"
    ALLOCATION_FAILURE = "allocation_failure"
    AGGREGATE_LIMIT = "aggregate_limit"
    CAPACITY_EXCEEDED = "capacity_exceeded"
    INVALID_BYTES = "invalid_bytes"
    SEALED = "sealed"
    WRITER_IN_USE = "writer_in_use"
    REVOKED = "revoked"


class PreparedSlotState(StrEnum):
    """Lifecycle phase of one prepared opaque slot."""

    MISSING = "missing"
    PREPARED = "prepared"
    ARMED = "armed"
    DISPATCH_POSSIBLE = "dispatch_possible"
    FINISHED = "finished"
    ABORTED_BEFORE_DISPATCH = "aborted_before_dispatch"
    UNCERTAIN = "uncertain"


class PreparedOuterOutcome(StrEnum):
    """Terminal outer execution outcome recorded by :meth:`PreparedStatementFrame.run`."""

    READY = "ready"
    RUNNING = "running"
    SUCCESS = "success"
    SQL_ERROR = "sql_error"
    EXECUTOR_EXCEPTION = "executor_exception"


@dataclass(slots=True)
class _Slot:
    name: str
    raw: bytearray
    epoch: int = 1
    phase: PreparedSlotState = PreparedSlotState.PREPARED


class _FrameState:
    __slots__ = ("exported", "outer", "owner_alive", "sealed", "slots", "values")

    def __init__(self, values: dict[str, dict[str, object]]) -> None:
        self.values: dict[str, dict[str, object]] = values
        self.slots: list[_Slot] = []
        self.owner_alive = True
        self.sealed = False
        self.exported = False
        self.outer = PreparedOuterOutcome.READY

    def find_slot(self, name: str) -> int | None:
        for index, slot in enumerate(self.slots):
            if slot.name == name:
                return index
        return None

    def admitted(self, candidate: dict[str, dict[str, object]]) -> bool:
        if len(candidate) > STATEMENT_EXTENSIONS_MAX_NAMESPACES:
            return False
        budget = copy.deepcopy(candidate)
        for slot in self.slots:
            budget[slot.name]["used_bytes"] = len(slot.raw)
        if not is_bounded_extension_json(budget, start_depth=1):
            return False
        rendered = json.dumps(
            budget,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
        return len(rendered) <= STATEMENT_EXTENSIONS_MAX_BYTES

    def encode_slot(self, index: int, payload: bytes) -> None:
        slot = self.slots[index]
        used = len(payload)
        slot.raw[:used] = payload
        if used < len(slot.raw):
            slot.raw[used:] = bytes(len(slot.raw) - used)
        wrapper = self.values[slot.name]
        wrapper["data"] = base64.b64encode(bytes(slot.raw)).decode("ascii")
        wrapper["used_bytes"] = used

    @staticmethod
    def revoke_slot(slot: _Slot) -> None:
        if slot.phase in {PreparedSlotState.ARMED, PreparedSlotState.DISPATCH_POSSIBLE}:
            slot.phase = (
                PreparedSlotState.UNCERTAIN
                if slot.phase == PreparedSlotState.DISPATCH_POSSIBLE
                else PreparedSlotState.ABORTED_BEFORE_DISPATCH
            )
            slot.epoch += 1

    def revoke_all(self) -> None:
        for slot in self.slots:
            self.revoke_slot(slot)


class FrozenStatementExtensions:
    """Terminal immutable token minted once by :meth:`PreparedStatementFrame.freeze`."""

    __slots__ = ("_outcome", "_values")

    def __init__(self) -> None:
        """Create an empty token."""
        self._values: dict[str, dict[str, object]] | None = None
        self._outcome = PreparedOuterOutcome.READY

    @property
    def is_empty(self) -> bool:
        """Return whether this token holds no frozen extensions."""
        return self._values is None

    def empty(self) -> bool:
        """Return whether this token holds no frozen extensions."""
        return self.is_empty

    def value(self) -> dict[str, dict[str, object]] | None:
        """Return a detached copy of the frozen extensions, or ``None``."""
        return None if self._values is None else copy.deepcopy(self._values)

    @property
    def outcome(self) -> PreparedOuterOutcome:
        """Return the recorded outer execution outcome."""
        return self._outcome

    def _receive_frozen(
        self,
        values: dict[str, dict[str, object]],
        outcome: PreparedOuterOutcome,
    ) -> None:
        self._values = values
        self._outcome = outcome

    def _transfer_to(self, destination: StatementExtensions) -> bool:
        if self._values is None or not destination._adopt_frozen(self._values):  # noqa: SLF001
            return False
        self._values = None
        self._outcome = PreparedOuterOutcome.READY
        return True


def adopt_frozen_extensions(
    destination: StatementExtensions,
    source: FrozenStatementExtensions,
) -> PreparedStatus:
    """Transfer ``source`` into an empty, non-frozen ``destination``.

    Failure never consumes ``source`` or mutates ``destination``.
    """
    return (
        PreparedStatus.OK
        if source._transfer_to(destination)  # noqa: SLF001 - friend handoff
        else PreparedStatus.INVALID_STATE
    )


class PreparedOpaqueWriter:
    """Single-slot writer handle armed by :meth:`PreparedStatementFrame.arm`."""

    __slots__ = ("_epoch", "_index", "_state")

    def __init__(self) -> None:
        """Create an unbound writer handle."""
        self._state: _FrameState | None = None
        self._index = 0
        self._epoch = 0

    def _active(self) -> tuple[_FrameState, _Slot] | None:
        state = self._state
        if state is None or not state.owner_alive or self._index >= len(state.slots):
            return None
        slot = state.slots[self._index]
        if slot.epoch != self._epoch or slot.phase not in {
            PreparedSlotState.ARMED,
            PreparedSlotState.DISPATCH_POSSIBLE,
        }:
            return None
        return state, slot

    def begin_dispatch(self) -> PreparedStatus:
        """Mark possible external provider dispatch before invoking a provider."""
        active = self._active()
        if active is None:
            return PreparedStatus.REVOKED
        _, slot = active
        if slot.phase != PreparedSlotState.ARMED:
            return PreparedStatus.INVALID_STATE
        slot.phase = PreparedSlotState.DISPATCH_POSSIBLE
        return PreparedStatus.OK

    def publish(self, data: bytes) -> PreparedStatus:
        """Publish bounded payload bytes into the pre-reserved slot."""
        active = self._active()
        if active is None:
            return PreparedStatus.REVOKED
        state, slot = active
        if len(data) > len(slot.raw):
            return PreparedStatus.CAPACITY_EXCEEDED
        state.encode_slot(self._index, data)
        return PreparedStatus.OK

    def finish(self) -> PreparedStatus:
        """Mark the slot finished and revoke further writes."""
        active = self._active()
        if active is None:
            return PreparedStatus.REVOKED
        _, slot = active
        slot.phase = PreparedSlotState.FINISHED
        slot.epoch += 1
        return PreparedStatus.OK

    def abort(self) -> PreparedStatus:
        """Revoke the writer, retaining the last published payload."""
        active = self._active()
        if active is None:
            return PreparedStatus.REVOKED
        _, slot = active
        _FrameState.revoke_slot(slot)
        return PreparedStatus.OK

    def _is_bound(self) -> bool:
        return self._state is not None

    def _bind(self, state: _FrameState, index: int, epoch: int) -> None:
        self._state = state
        self._index = index
        self._epoch = epoch

    def __del__(self) -> None:
        """Ensure an unclosed writer revokes its slot on cleanup."""
        self.abort()


class PreparedStatementFrame:
    """Caller-owned pre-allocated result publication frame."""

    __slots__ = ("_closed", "_state")

    def __init__(self) -> None:
        """Create an uninitialized frame."""
        self._closed = False
        self._state: _FrameState | None = None

    def initialize(self, baseline: StatementExtensions | None = None) -> PreparedStatus:
        """Initialize the frame, optionally from a validated baseline."""
        if self._closed or self._state is not None:
            return PreparedStatus.INVALID_STATE
        self._state = _FrameState({} if baseline is None else baseline.value())
        return PreparedStatus.OK

    def set(self, name: str, value: object) -> PreparedStatus:  # noqa: PLR0911
        """Insert or update a plain extension namespace before sealing."""
        state = self._state
        if state is None:
            return PreparedStatus.UNINITIALIZED
        if state.sealed:
            return PreparedStatus.SEALED
        if not is_valid_extension_name(name):
            return PreparedStatus.AGGREGATE_LIMIT
        if not isinstance(value, dict):
            return PreparedStatus.INVALID_VALUE
        if state.find_slot(name) is not None:
            return PreparedStatus.DUPLICATE_NAMESPACE
        typed_value = cast("dict[str, object]", value)
        if not is_bounded_extension_json(typed_value, start_depth=2):
            return PreparedStatus.AGGREGATE_LIMIT
        pending = copy.deepcopy(state.values)
        pending[name] = copy.deepcopy(typed_value)
        if state.admitted(pending):
            state.values = pending
            return PreparedStatus.OK
        return PreparedStatus.AGGREGATE_LIMIT

    def prepare_opaque(  # noqa: PLR0911
        self,
        name: str,
        capacity: int,
        initial: bytes = b"",
    ) -> PreparedStatus:
        """Reserve a fixed-capacity opaque base64 slot before sealing."""
        state = self._state
        if state is None:
            return PreparedStatus.UNINITIALIZED
        if state.sealed:
            return PreparedStatus.SEALED
        if not is_valid_extension_name(name):
            return PreparedStatus.AGGREGATE_LIMIT
        if capacity < 0 or len(initial) > capacity or capacity > STATEMENT_EXTENSIONS_MAX_BYTES:
            return PreparedStatus.CAPACITY_EXCEEDED
        if name in state.values:
            return PreparedStatus.DUPLICATE_NAMESPACE
        extent = 4 * ((capacity + 2) // 3)
        pending = copy.deepcopy(state.values)
        pending[name] = {
            "encoding": "base64",
            "used_bytes": capacity,
            "data": "A" * extent,
        }
        if not state.admitted(pending):
            return PreparedStatus.AGGREGATE_LIMIT
        slot_index = len(state.slots)
        state.slots.append(_Slot(name=name, raw=bytearray(capacity)))
        state.values = pending
        state.encode_slot(slot_index, initial)
        return PreparedStatus.OK

    def arm(self, name: str, writer: PreparedOpaqueWriter) -> PreparedStatus:
        """Arm a prepared slot into ``writer`` and seal the frame layout."""
        state = self._state
        if state is None:
            return PreparedStatus.UNINITIALIZED
        if state.outer not in {PreparedOuterOutcome.READY, PreparedOuterOutcome.RUNNING}:
            return PreparedStatus.INVALID_STATE
        if writer._is_bound():  # noqa: SLF001 - friend handoff
            return PreparedStatus.WRITER_IN_USE
        index = state.find_slot(name)
        if index is None:
            return PreparedStatus.INVALID_VALUE
        slot = state.slots[index]
        if slot.phase != PreparedSlotState.PREPARED:
            return PreparedStatus.INVALID_STATE
        writer._bind(state, index, slot.epoch)  # noqa: SLF001 - friend handoff
        state.sealed = True
        slot.phase = PreparedSlotState.ARMED
        return PreparedStatus.OK

    def extensions(self) -> dict[str, dict[str, object]] | None:
        """Return a copy of the frame's extension tree, or ``None``."""
        return None if self._state is None else copy.deepcopy(self._state.values)

    def slot_state(self, name: str) -> PreparedSlotState:
        """Return the current phase of slot ``name``."""
        state = self._state
        if state is None:
            return PreparedSlotState.MISSING
        index = state.find_slot(name)
        return PreparedSlotState.MISSING if index is None else state.slots[index].phase

    @property
    def outcome(self) -> PreparedOuterOutcome:
        """Return the recorded outer execution outcome."""
        return PreparedOuterOutcome.READY if self._state is None else self._state.outer

    def run(self, executor: Callable[[PreparedStatementFrame], bool]) -> PreparedStatus:
        """Run ``executor`` once inside an exception fence and revoke writers."""
        state = self._state
        if state is None:
            return PreparedStatus.UNINITIALIZED
        if not state.sealed or state.outer != PreparedOuterOutcome.READY:
            return PreparedStatus.INVALID_STATE
        state.outer = PreparedOuterOutcome.RUNNING
        try:
            succeeded = bool(executor(self))
            state.outer = (
                PreparedOuterOutcome.SUCCESS if succeeded else PreparedOuterOutcome.SQL_ERROR
            )
        except Exception:  # noqa: BLE001 - intentional local exception fence
            state.outer = PreparedOuterOutcome.EXECUTOR_EXCEPTION
        finally:
            if state.outer == PreparedOuterOutcome.RUNNING:
                state.outer = PreparedOuterOutcome.EXECUTOR_EXCEPTION
            state.revoke_all()
        return PreparedStatus.OK

    def freeze(self, output: FrozenStatementExtensions) -> PreparedStatus:
        """Export a sealed terminal frame once into an empty frozen token."""
        state = self._state
        if state is None:
            return PreparedStatus.UNINITIALIZED
        if (
            not state.sealed
            or state.exported
            or not output.is_empty
            or state.outer in {PreparedOuterOutcome.READY, PreparedOuterOutcome.RUNNING}
        ):
            return PreparedStatus.INVALID_STATE
        output._receive_frozen(copy.deepcopy(state.values), state.outer)  # noqa: SLF001 - friend handoff
        state.exported = True
        return PreparedStatus.OK

    def close(self) -> None:
        """Revoke all writers and mark the frame owner inactive."""
        if self._state is not None:
            self._state.revoke_all()
            self._state.owner_alive = False
            self._state = None
        self._closed = True

    def __del__(self) -> None:
        """Revoke all writers when the frame is destroyed."""
        self.close()
