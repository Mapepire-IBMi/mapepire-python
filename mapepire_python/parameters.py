"""Convert Python parameter values to forms Mapepire Server can bind."""

import base64
import datetime
import re
from decimal import Decimal
from typing import Any, Iterator

from pep249 import OperationalError, ProgrammingError

BINARY_TYPES = (bytes, bytearray, memoryview)

# The server reads a DATE parameter by position, in the connection's date format.
DATE_FORMAT_QUERY = "VALUES CAST('2024-02-29' AS DATE)"
ISO_DATE = "{y}-{m}-{d}"
DATE_TEMPLATES = {
    ("02", "29"): "{m}/{d}/{y}",
    ("29", "02"): "{d}/{m}/{y}",
    ("24", "060"): "{y}/{j}",
}


def accepts_base64(version: str) -> bool:
    """Whether this server version decodes binary parameters as base64 (2.4.0+) instead of hex."""
    match = re.match(r"(\d+)\.(\d+)", version)
    # Guessing would be unsafe: hex digits are also valid base64, so the wrong bytes could be stored.
    if match is None:
        raise OperationalError(f"Unrecognized Mapepire Server version: {version!r}")
    return (int(match[1]), int(match[2])) >= (2, 4)


def date_template(shown: str) -> str:
    """How to write dates for a server that shows the date in DATE_FORMAT_QUERY as `shown`."""
    # Falling back to ISO is safe: a server using another order rejects it instead of misreading it.
    return DATE_TEMPLATES.get(tuple(re.findall(r"\d+", shown)[:2]), ISO_DATE)


def _leaves(value: Any) -> Iterator[Any]:
    if isinstance(value, dict):
        value = list(value.values())
    if isinstance(value, (list, tuple)):
        for item in value:
            yield from _leaves(item)
    else:
        yield value


def _is_date(value: Any) -> bool:
    return isinstance(value, datetime.date) and not isinstance(value, datetime.datetime)


def has_binary(value: Any) -> bool:
    """Whether a parameter, or any parameter nested in it, is binary."""
    return any(isinstance(v, BINARY_TYPES) for v in _leaves(value))


def has_date(value: Any) -> bool:
    """Whether a parameter, or any parameter nested in it, is a date."""
    return any(map(_is_date, _leaves(value)))


def to_bindable(value: Any, use_base64: bool = False, date_format: str = ISO_DATE) -> Any:
    """Convert a parameter, or every parameter nested in it, to a value the server can bind."""
    if isinstance(value, (list, tuple)):
        return [to_bindable(v, use_base64, date_format) for v in value]
    if isinstance(value, dict):
        return {k: to_bindable(v, use_base64, date_format) for k, v in value.items()}
    if isinstance(value, bool):
        return int(value)
    if value is None or isinstance(value, (str, int, float)):
        return value
    if isinstance(value, Decimal):
        return format(value, "f")
    if _is_date(value):
        y, m, d = value.isoformat().split("-")
        return date_format.format(y=y, m=m, d=d, j=f"{value.timetuple().tm_yday:03}")
    if isinstance(value, datetime.datetime):
        return value.replace(tzinfo=None).isoformat(" ", "microseconds")
    if isinstance(value, datetime.time):
        return value.replace(tzinfo=None).isoformat("seconds")
    if isinstance(value, BINARY_TYPES):
        data = bytes(value)
        return base64.b64encode(data).decode("ascii") if use_base64 else data.hex()
    raise ProgrammingError(f"Unsupported parameter type: {type(value).__name__}")
