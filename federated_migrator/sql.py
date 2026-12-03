"""SQL text helpers. Everything sent to Spark is built from these, so this is
the only place identifiers and literals are rendered."""

from __future__ import annotations

import datetime as _dt
import re
from typing import Iterable


class ConfigError(ValueError):
    """Bad configuration, unsupported key type, unsafe identifier, or a
    pre-flight check that failed before anything was read."""


_CTRL = re.compile(r"[\x00-\x1f\x7f]")
_PART = re.compile(r"`(?:[^`]|``)+`|[^.`]+")
_INTEGRAL = ("tinyint", "smallint", "int", "bigint")
_FIXED_ZONE = re.compile(r"^(UTC|GMT|UCT|Z|ETC/UTC|ETC/GMT|ETC/UCT|(UTC|GMT)?[+-]\d{1,2}(:?\d{2})?)$")


def qi(name: str) -> str:
    """Backtick-quote one identifier part."""
    if not isinstance(name, str) or not name.strip() or _CTRL.search(name):
        raise ConfigError(f"unsafe identifier: {name!r}")
    return "`" + name.replace("`", "``") + "`"


def parts(fqn: str, n: int) -> list[str]:
    """Split catalog.schema.table (backticked parts allowed) into n parts."""
    found = _PART.findall(fqn or "")
    if len(found) != n or ".".join(found) != (fqn or "").strip():
        raise ConfigError(f"expected a {n}-part name, got {fqn!r}")
    return [p[1:-1].replace("``", "`") if p.startswith("`") else p for p in found]


def qn(fqn: str, n: int = 3) -> str:
    return ".".join(qi(p) for p in parts(fqn, n))


def text(value: str) -> str:
    """A string literal. Backslash escapes work on every Spark version;
    doubled quotes do not."""
    if _CTRL.search(value):
        raise ConfigError("control character in string literal")
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def is_timestamp(key_type: str) -> bool:
    return key_type.lower() in ("timestamp", "timestamp_ntz")


def key_literal(value: str, key_type: str) -> str:
    """Render a key value as a literal of the key column's own type.

    `value` is the key as Spark printed it (CAST(k AS STRING)), so no value
    passes through Python date or decimal types and no time zone is applied
    twice. A literal of the column's type keeps the comparison free of casts
    on the column side, which is what lets the source seek on its index.
    """
    t = key_type.lower()
    if t in _INTEGRAL and re.fullmatch(r"-?\d+", value):
        return value
    if t.startswith("decimal") and re.fullmatch(r"-?\d+(\.\d+)?", value):
        return value + "BD"
    if t == "date" and re.fullmatch(r"\d{4}-\d\d-\d\d", value):
        return f"DATE'{value}'"
    if is_timestamp(t) and re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(\.\d{1,6})?", value):
        return ("TIMESTAMP_NTZ" if t.endswith("ntz") else "TIMESTAMP") + f"'{value}'"
    raise ConfigError(f"cannot use {value!r} as a {key_type} split key")


def in_list(values: Iterable[str], key_type: str) -> str:
    """Comma-separated literals for `key IN (...)`."""
    return ", ".join(key_literal(v, key_type) for v in values)


def next_millisecond(value: str) -> str:
    """The first whole millisecond after a timestamp printed by Spark.

    Used as the exclusive end of the last range of a timestamp key. Spark keeps
    microseconds while SQL Server's datetime2 can hold 100 ns, so `<= max` would
    drop a row whose real value lies a fraction above the value Spark saw. The
    result never has more than three fractional digits, which every SQL Server
    date-time type can parse.
    """
    stamp = _dt.datetime.fromisoformat(value)
    stamp = stamp.replace(microsecond=stamp.microsecond // 1000 * 1000) + _dt.timedelta(milliseconds=1)
    return stamp.strftime("%Y-%m-%d %H:%M:%S.") + f"{stamp.microsecond // 1000:03d}"


def fixed_offset_zone(zone: str) -> bool:
    """True for UTC and other zones without daylight saving shifts."""
    return bool(_FIXED_ZONE.match((zone or "").strip().upper()))


def check_key_type(key_type: str) -> None:
    t = key_type.lower()
    if not (t in _INTEGRAL or t.startswith("decimal") or t == "date" or is_timestamp(t)):
        raise ConfigError(
            f"split key type {key_type} is not supported: use an integer, decimal, date or "
            "timestamp column (strings and GUIDs sort differently on SQL Server and Spark)"
        )
