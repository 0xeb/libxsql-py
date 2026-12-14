# Copyright (c) 2024-2026 Elias Bachaalany
# SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
"""Bound HTTP query parameter codec and request envelope builders."""

from __future__ import annotations

import base64
import binascii
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, cast

if TYPE_CHECKING:
    from .types import SQLiteValue

BOUND_QUERY_PROTOCOL: Final = "xsql.bound-query.v1"
_INT64_MIN: Final = -(1 << 63)
_INT64_MAX: Final = (1 << 63) - 1
_VALUE_FIELD_COUNT: Final = 2
_INT64_PATTERN: Final = re.compile(r"\A-?[0-9]+\Z")
_FLOAT64_PATTERN: Final = re.compile(r"\A-?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?\Z")
_BASE64_CHARS: Final = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/="
)


@dataclass(frozen=True, slots=True)
class BoundQueryRequestOptions:
    """Optional fields for :func:`make_bound_query_request`."""

    expected_source: str | None = None
    include_sql: bool | None = None


def _require_valid_utf8(text: str) -> None:
    try:
        text.encode("utf-8", errors="strict")
    except UnicodeEncodeError as exc:
        msg = "bound request requires valid UTF-8"
        raise ValueError(msg) from exc


def _format_float64(value: float) -> str:
    if not math.isfinite(value):
        msg = "float64 parameter must be finite"
        raise ValueError(msg)
    if value == 0.0:
        return "-0" if math.copysign(1.0, value) < 0 else "0"
    return repr(value)


def _decode_canonical_base64(value: str) -> bytes:
    if len(value) % 4 != 0 or any(ch not in _BASE64_CHARS for ch in value):
        msg = "invalid base64 parameter"
        raise ValueError(msg)
    try:
        raw = base64.b64decode(value.encode("ascii"), validate=True)
    except (binascii.Error, ValueError) as exc:
        msg = "invalid base64 parameter"
        raise ValueError(msg) from exc
    if base64.b64encode(raw).decode("ascii") != value:
        msg = "invalid base64 parameter"
        raise ValueError(msg)
    return raw


def encode_query_parameters(params: Sequence[object]) -> list[dict[str, str]]:
    """Encode typed SQLite parameters into the ``xsql.bound-query.v1`` wire array.

    Args:
        params: Sequence of SQLite values (``None``, ``int``, ``float``, ``str``,
            or ``bytes``).

    Returns:
        JSON-serializable list of typed parameter objects.

    Raises:
        ValueError: When a float is non-finite, an integer exceeds int64 bounds,
            or a string contains invalid Unicode surrogates.
        TypeError: When an unsupported parameter type is supplied.
    """
    encoded: list[dict[str, str]] = []
    for param in params:
        if param is None:
            encoded.append({"type": "null"})
        elif isinstance(param, bool):
            encoded.append({"type": "int64", "value": "1" if param else "0"})
        elif isinstance(param, int):
            if not _INT64_MIN <= param <= _INT64_MAX:
                msg = "int64 parameter out of range"
                raise ValueError(msg)
            encoded.append({"type": "int64", "value": str(param)})
        elif isinstance(param, float):
            encoded.append({"type": "float64", "value": _format_float64(param)})
        elif isinstance(param, str):
            _require_valid_utf8(param)
            encoded.append({"type": "text", "value": param})
        elif isinstance(param, bytes):
            encoded.append(
                {
                    "type": "blob",
                    "base64": base64.b64encode(param).decode("ascii"),
                }
            )
        else:
            msg = "unsupported parameter type"
            raise TypeError(msg)
    return encoded


def _decode_int64_param(raw: str) -> int:
    if not _INT64_PATTERN.fullmatch(raw):
        msg = "invalid int64 parameter"
        raise ValueError(msg)
    parsed = int(raw)
    if not _INT64_MIN <= parsed <= _INT64_MAX:
        msg = "invalid int64 parameter"
        raise ValueError(msg)
    return parsed


def _decode_float64_param(raw: str) -> float:
    if not _FLOAT64_PATTERN.fullmatch(raw):
        msg = "invalid float64 parameter"
        raise ValueError(msg)
    parsed = float(raw)
    mantissa = raw.partition("e")[0].partition("E")[0]
    if not math.isfinite(parsed) or (parsed == 0.0 and any("1" <= ch <= "9" for ch in mantissa)):
        msg = "invalid float64 parameter"
        raise ValueError(msg)
    return parsed


def _decode_typed_value(kind: str, raw: str) -> SQLiteValue:
    if kind == "text":
        _require_valid_utf8(raw)
        return raw
    if kind == "int64":
        return _decode_int64_param(raw)
    if kind == "float64":
        return _decode_float64_param(raw)
    if kind == "blob":
        return _decode_canonical_base64(raw)
    msg = "unsupported parameter type"
    raise ValueError(msg)


def _decode_one_parameter(entry: object) -> SQLiteValue:
    if not isinstance(entry, Mapping):
        msg = "parameter requires a type"
        raise ValueError(msg)  # noqa: TRY004 - wire protocol errors are ValueError
    obj = cast("Mapping[str, object]", entry)
    kind = obj.get("type")
    if not isinstance(kind, str):
        msg = "parameter requires a type"
        raise ValueError(msg)  # noqa: TRY004 - wire protocol errors are ValueError
    if kind == "null":
        if len(obj) != 1:
            msg = "null parameter has extra fields"
            raise ValueError(msg)
        return None
    key = "base64" if kind == "blob" else "value"
    raw = obj.get(key)
    if len(obj) != _VALUE_FIELD_COUNT or not isinstance(raw, str):
        msg = "parameter requires exactly one string value"
        raise ValueError(msg)
    return _decode_typed_value(kind, raw)


def decode_query_parameters(params: object) -> tuple[SQLiteValue, ...]:
    """Decode a ``xsql.bound-query.v1`` JSON parameter array without leaking values.

    Args:
        params: Parsed JSON value expected to be a list of typed parameter
            objects.

    Returns:
        Tuple of normalized SQLite parameter values.

    Raises:
        ValueError: When the structure, type tag, or encoding is invalid.
    """
    if not isinstance(params, list):
        msg = "params must be an array"
        raise ValueError(msg)  # noqa: TRY004 - wire protocol errors are ValueError
    return tuple(_decode_one_parameter(entry) for entry in cast("list[object]", params))


def make_bound_query_request(
    sql: str,
    params: Sequence[object],
    options: BoundQueryRequestOptions | None = None,
) -> dict[str, object]:
    """Construct a canonical ``xsql.bound-query.v1`` JSON request object.

    An explicit empty ``params`` sequence still selects the bound protocol.
    SQL text is preserved verbatim and not parsed here.

    Args:
        sql: Single SQL statement text.
        params: Bound parameter sequence.
        options: Optional ``expected_source`` and ``include_sql`` fields.

    Returns:
        JSON-compatible request dictionary.
    """
    _require_valid_utf8(sql)
    opts = options or BoundQueryRequestOptions()
    if opts.expected_source is not None:
        if not opts.expected_source:
            msg = "expected source must be nonempty"
            raise ValueError(msg)
        _require_valid_utf8(opts.expected_source)
    result: dict[str, object] = {
        "protocol": BOUND_QUERY_PROTOCOL,
        "sql": sql,
        "params": encode_query_parameters(params),
    }
    if opts.expected_source is not None:
        result["expected_source"] = opts.expected_source
    if opts.include_sql is not None:
        result["include_sql"] = opts.include_sql
    return result
