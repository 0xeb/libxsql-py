# Copyright (c) 2024-2026 Elias Bachaalany
# SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
"""Safe single-statement SQL preflight and fast splitting helpers."""

from __future__ import annotations

from typing import TYPE_CHECKING

import apsw

if TYPE_CHECKING:
    from collections.abc import Callable

_TRIVIA_CHARS = frozenset(" \t\r\n\f;\ufeff")
_SPACE_CHARS = frozenset(" \t\r\n\f")
_QUOTE_CHARS = frozenset("'\"`[")
_PARAM_PREFIXES = frozenset("$:@#")
_NON_ASCII_MIN = 0x80


def _is_id_char(ch: str) -> bool:
    return (
        ("A" <= ch <= "Z")
        or ("a" <= ch <= "z")
        or ("0" <= ch <= "9")
        or ch in {"_", "$"}
        or ord(ch) >= _NON_ASCII_MIN
    )


def _scan_quoted(sql: str, pos: int) -> int:
    length = len(sql)
    ch = sql[pos]
    close = "]" if ch == "[" else ch
    pos += 1
    while pos < length:
        cur = sql[pos]
        pos += 1
        if cur != close:
            continue
        if close != "]" and pos < length and sql[pos] == close:
            pos += 1
        else:
            break
    return pos


def _scan_comment(sql: str, pos: int) -> int | None:
    length = len(sql)
    if sql.startswith("--", pos):
        nl = sql.find("\n", pos + 2)
        return length if nl == -1 else nl + 1
    if sql.startswith("/*", pos):
        end = sql.find("*/", pos + 2)
        return length if end == -1 else end + 2
    return None


def _scan_param_token(sql: str, pos: int) -> int:
    length = len(sql)
    pos += 1
    names = 0
    while pos < length:
        if _is_id_char(sql[pos]):
            names += 1
            pos += 1
        elif sql.startswith("::", pos):
            pos += 2
        elif sql[pos] == "(" and names > 0:
            pos += 1
            while pos < length and sql[pos] not in _SPACE_CHARS and sql[pos] != ")":
                pos += 1
            if pos == length or sql[pos] != ")":
                msg = "Invalid prepared SQL parameter token"
                raise ValueError(msg)
            pos += 1
            break
        else:
            break
    if names == 0:
        msg = "Invalid prepared SQL parameter token"
        raise ValueError(msg)
    return pos


def skip_prepared_sql_trivia(sql: str, pos: int = 0) -> int:
    """Skip leading whitespace, semicolons, UTF-8 BOMs, and SQL comments."""
    length = len(sql)
    while pos < length:
        if sql[pos] in _TRIVIA_CHARS:
            pos += 1
        elif (after := _scan_comment(sql, pos)) is not None:
            pos = after
        else:
            break
    return pos


def prepared_sql_is_pragma(sql: str) -> bool:
    """Return whether ``sql`` begins with PRAGMA (including EXPLAIN wrappers)."""
    pos = 0
    length = len(sql)

    def next_token() -> str:
        nonlocal pos
        pos = skip_prepared_sql_trivia(sql, pos)
        start = pos
        while pos < length and _is_id_char(sql[pos]):
            pos += 1
        return sql[start:pos].lower()

    word = next_token()
    if word == "explain":
        word = next_token()
        if word == "query":
            if next_token() != "plan":
                return False
            word = next_token()
    return word == "pragma"


def _next_prepared_token(sql: str, pos: int) -> tuple[int, bool]:
    ch = sql[pos]
    if ch in _PARAM_PREFIXES:
        return _scan_param_token(sql, pos), True
    if _is_id_char(ch):
        length = len(sql)
        pos += 1
        while pos < length and _is_id_char(sql[pos]):
            pos += 1
        return pos, False
    if ch in _QUOTE_CHARS:
        return _scan_quoted(sql, pos), False
    if (after := _scan_comment(sql, pos)) is not None:
        return after, False
    return pos + 1, False


def collect_safe_prepared_statement(
    sql: str,
    *,
    interrupted: Callable[[], bool] | None = None,
) -> str:
    """Validate and extract exactly one non-PRAGMA, NUL-free SQL statement.

    Raises:
        ValueError: When SQL contains NUL bytes, PRAGMA, invalid parameter
            tokens, empty/multi-statement input, or is interrupted.
    """
    if "\x00" in sql:
        msg = "Prepared SQL cannot contain NUL bytes"
        raise ValueError(msg)
    if prepared_sql_is_pragma(sql):
        msg = "Prepared SQL does not support PRAGMA statements"
        raise ValueError(msg)
    start = skip_prepared_sql_trivia(sql, 0)
    length = len(sql)
    if start == length:
        msg = "Prepared SQL requires exactly one statement"
        raise ValueError(msg)

    completion_parts: list[str] = []
    i = start
    while i < length:
        if interrupted is not None and interrupted():
            msg = "Statement preflight interrupted"
            raise ValueError(msg)
        begin = i
        ch = sql[i]
        i, is_param = _next_prepared_token(sql, i)
        completion_parts.append("?" if is_param else sql[begin:i])
        if ch == ";" and apsw.complete("".join(completion_parts)):
            if skip_prepared_sql_trivia(sql, i) != length:
                msg = "Prepared SQL requires exactly one statement"
                raise ValueError(msg)
            return sql[start:i]
    return sql[start:]


def split_sql_statements(script: str) -> list[str]:
    """Split a multi-statement SQL script in O(N) using SQLite completion at ';'."""
    statements: list[str] = []
    parts: list[str] = []
    length = len(script)
    i = 0
    while i < length:
        begin = i
        ch = script[i]
        if ch in _QUOTE_CHARS:
            i = _scan_quoted(script, i)
            parts.append(script[begin:i])
        elif (after := _scan_comment(script, i)) is not None:
            i = after
            parts.append(script[begin:i])
        else:
            i += 1
            parts.append(ch)
            if ch == ";" and apsw.complete(candidate := "".join(parts)):
                if trimmed := candidate.strip():
                    statements.append(trimmed)
                parts.clear()
    if tail := "".join(parts).strip():
        statements.append(tail)
    return statements
