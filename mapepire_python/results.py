"""Convert numbers in Mapepire Server responses to the Python type of their SQL type."""

from decimal import Decimal
from typing import Any, Dict, List

NUMERIC_TYPES: Dict[str, Any] = {
    "DECIMAL": Decimal,
    "NUMERIC": Decimal,
    "DECFLOAT": Decimal,
    "FLOAT": float,
    "DOUBLE": float,
    "REAL": float,
}


def convert_numbers(response: Dict[str, Any], columns: List[Dict[str, Any]]) -> None:
    """Convert a response's numeric cells and output parameters in place."""
    for parm in response.get("output_parms") or []:
        if parm["type"] in NUMERIC_TYPES and parm.get("value") is not None:
            parm["value"] = NUMERIC_TYPES[parm["type"]](parm["value"])

    rows = response.get("data") or []
    is_keyed = bool(rows) and isinstance(rows[0], dict)
    # Keyed rows hold one value per name; for duplicate names the server sends the last column's.
    types = {col["name"] if is_keyed else i: col["type"] for i, col in enumerate(columns)}
    for key, sql_type in types.items():
        if sql_type in NUMERIC_TYPES:
            for row in rows:
                if row[key] is not None:
                    row[key] = NUMERIC_TYPES[sql_type](row[key])
