"""Shared constants, helpers and exceptions used by both databases."""
from datetime import datetime, timezone

# Record layout: one record per row of sales_data_dictionary.csv.
# column_name is the primary key. The rest are editable attributes.
FIELDS = ["column_name", "description", "data_type", "example_value", "business_meaning"]
EDITABLE = FIELDS[1:]
PLACEMENTS = ("sql", "nosql", "both")
NODES = ("sql", "nosql")

CSV_HEADERS = {
    "Column_Name": "column_name",
    "Description": "description",
    "Data_Type": "data_type",
    "Example_Value": "example_value",
    "Business_Meaning": "business_meaning",
}


class DbError(Exception):
    """Base class. `status` is the HTTP status the API returns."""
    status = 500


class NodeUnavailable(DbError):
    status = 503


class Conflict(DbError):
    status = 409


class NotFound(DbError):
    status = 404


class ValidationError(DbError):
    status = 400


def now_iso() -> str:
    # Fixed-width UTC timestamp, so plain string comparison orders correctly.
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def clean_fields(data: dict) -> dict:
    """Keep only known text fields from user input and trim whitespace."""
    out = {}
    for f in FIELDS:
        if f in data and data[f] is not None:
            out[f] = str(data[f]).strip()
    return out


def same_copy(a, b) -> bool:
    """True when two copies of a record are identical, metadata included."""
    if a is None or b is None:
        return a is b
    keys = FIELDS + ["placement", "version", "updated_at"]
    return all(a.get(k) == b.get(k) for k in keys)
