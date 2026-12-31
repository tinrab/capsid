"""Failures of Capsid, one class per category.

Every failure reads `{"failure": CATEGORY, "reason": ...}`, whether it comes
from the API, the guest API, or the `capsid` command under `--json`, and
becomes the class of its category:

    try:
        sandbox.fs.read("/etc/missing")
    except capsidpy.NotFound:
        ...
"""

import json
from typing import Any


class CapsidError(Exception):
    """A failure of Capsid: its category, its reason, and any fields beside them.

    `status` is the HTTP status of a failure the API answered, and `None` for
    one the `capsid` command reported. `details` holds the failure's other
    fields, such as a refused ledger write's `next` and `epoch`.
    """

    category = "internal"

    def __init__(
        self,
        reason: str,
        *,
        status: int | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(reason)
        self.reason = reason
        self.status = status
        self.details = details or {}

    def __str__(self) -> str:
        return f"{self.category}: {self.reason}"


class Internal(CapsidError):
    """Capsid failed in a way the caller can't fix."""

    category = "internal"


class InvalidInput(CapsidError):
    """The request is malformed or names something impossible."""

    category = "invalid_input"


class NotFound(CapsidError):
    """What the request names doesn't exist."""

    category = "not_found"


class Conflict(CapsidError):
    """The request conflicts with the current state, such as a name in use."""

    category = "conflict"


class PreconditionFailed(CapsidError):
    """A condition of the request, such as `if_match`, did not hold."""

    category = "precondition_failed"


class Busy(CapsidError):
    """Capsid can't take the request now; the same request may work later."""

    category = "busy"


class QuotaExceeded(CapsidError):
    """The request would go past a quota or a budget."""

    category = "quota_exceeded"


class StorageFull(CapsidError):
    """A disk that the request needs is full."""

    category = "storage_full"


class PermissionDenied(CapsidError):
    """The caller's roles don't allow the request."""

    category = "permission_denied"


class Unauthenticated(CapsidError):
    """The request carries no valid credentials."""

    category = "unauthenticated"


class TimedOut(CapsidError):
    """The request ran out of time."""

    category = "timed_out"


class Unsupported(CapsidError):
    """This Capsid, or this host, can't do what the request asks."""

    category = "unsupported"


CLASSES: dict[str, type[CapsidError]] = {
    cls.category: cls
    for cls in (
        Internal,
        InvalidInput,
        NotFound,
        Conflict,
        PreconditionFailed,
        Busy,
        QuotaExceeded,
        StorageFull,
        PermissionDenied,
        Unauthenticated,
        TimedOut,
        Unsupported,
    )
}

# The category of an HTTP status, for a reply that carries no failure body.
STATUSES = {
    400: "invalid_input",
    401: "unauthenticated",
    403: "permission_denied",
    404: "not_found",
    408: "timed_out",
    409: "conflict",
    411: "invalid_input",
    412: "precondition_failed",
    413: "invalid_input",
    415: "invalid_input",
    421: "busy",
    422: "invalid_input",
    429: "quota_exceeded",
    501: "unsupported",
    503: "busy",
    504: "timed_out",
    507: "storage_full",
}


def failure(
    category: str,
    reason: str,
    *,
    status: int | None = None,
    details: dict[str, Any] | None = None,
) -> CapsidError:
    """The exception of `category`; an unknown category is internal."""
    return CLASSES.get(category, Internal)(reason, status=status, details=details)


def from_fields(body: dict[str, Any], status: int | None = None) -> CapsidError:
    """The exception that a failure's fields describe."""
    details = {
        key: value for key, value in body.items() if key not in ("failure", "reason")
    }
    reason = str(body.get("reason") or "Capsid request failed")
    return failure(body["failure"], reason, status=status, details=details)


def from_body(data: bytes, status: int | None = None) -> CapsidError:
    """The exception a failure body describes.

    A body that isn't one, such as a proxy's error page, keeps its text as the
    reason and takes its category from `status`.
    """
    try:
        body = json.loads(data)
    except ValueError:
        body = None
    if isinstance(body, dict) and isinstance(body.get("failure"), str):
        return from_fields(body, status)
    reason = data.decode(errors="replace").strip() or f"HTTP status {status}"
    return failure(STATUSES.get(status or 0, "internal"), reason, status=status)
