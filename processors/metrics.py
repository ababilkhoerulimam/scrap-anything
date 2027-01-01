"""Shared numeric parsing for social counters."""

import re
from typing import Any

_SUFFIX_MULTIPLIERS = {
    "rb": 1_000,
    "ribu": 1_000,
    "k": 1_000,
    "jt": 1_000_000,
    "juta": 1_000_000,
    "m": 1_000_000,
    "b": 1_000_000_000,
}

_NUMBER = re.compile(r"([-+]?\d[\d.,]*)")


def _parse_number(raw: str) -> float:
    """Parses a digit string whose separators may be thousands or decimal.

    The last separator is decimal when 1-2 digits follow it; otherwise every
    separator is a thousands separator.
    """
    sign = 1.0
    if raw[0] in "+-":
        if raw[0] == "-":
            sign = -1.0
        raw = raw[1:]
    last_sep = max(raw.rfind("."), raw.rfind(","))
    if last_sep == -1:
        return sign * float(raw)
    digits_after = len(raw) - last_sep - 1
    if 1 <= digits_after <= 2:
        integer_part = re.sub(r"[.,]", "", raw[:last_sep])
        return sign * float(f"{integer_part}.{raw[last_sep + 1:]}")
    return sign * float(re.sub(r"[.,]", "", raw))


def parse_count(value: Any) -> int:
    """Parses a social counter into an int.

    Handles plain digits, Indonesian thousands separators such as 1.234,
    decimal commas with a suffix such as 1,2 rb, English suffixes such as
    1.2K, and blank strings, all of which appear in the harvested corpora.
    """
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if value is None:
        return 0

    text = str(value).replace("\u00a0", " ").strip().lower()
    if not text:
        return 0

    match = _NUMBER.search(text)
    if not match:
        return 0

    raw = match.group(1).rstrip(".,")
    rest = text[match.end():].strip()
    suffix = rest.split()[0] if rest else ""
    multiplier = _SUFFIX_MULTIPLIERS.get(suffix, 1)
    number = _parse_number(raw)
    return int(round(number * multiplier))
