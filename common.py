"""Shared constants, helpers and exceptions used by both databases."""
from datetime import datetime, timezone
import re

RECORD_KEY = "record_id"
FIELDS = [RECORD_KEY]
EDITABLE = []
PLACEMENTS = ("sql", "nosql", "both")
NODES = ("sql", "nosql")


def configure_fields(fields):
    """Set the CSV-backed fields used by both database implementations."""
    normalized = list(fields)
    if not normalized or "Transaction_ID" not in normalized:
        raise ValueError("The transaction CSV must include Transaction_ID.")
    if len(set(normalized)) != len(normalized) or RECORD_KEY in normalized:
        raise ValueError("Transaction CSV field names must be unique.")
    if any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", field) for field in normalized):
        raise ValueError("Transaction CSV contains an invalid field name.")
    EDITABLE[:] = normalized
    FIELDS[:] = [RECORD_KEY, *normalized]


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
    for f in EDITABLE:
        if f in data and data[f] is not None:
            out[f] = str(data[f]).strip()
    return out


def same_copy(a, b) -> bool:
    """True when two copies of a record are identical, metadata included."""
    if a is None or b is None:
        return a is b
    keys = FIELDS + ["placement", "version", "updated_at"]
    return all(a.get(k) == b.get(k) for k in keys)
