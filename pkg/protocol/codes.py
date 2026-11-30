"""Defines response codes and client-side handling classifications."""
from enum import IntEnum


class Code(IntEnum):
    """Defines response codes and their client-side handling properties."""
    OK = 200
    UNAUTHORIZED = 401
    FORBIDDEN = 403
    CONFLICT = 409
    GONE = 410
    UNPROCESSABLE = 422
    TOO_MANY_REQUESTS = 429
    UNAVAILABLE = 503

    @property
    def is_success(self) -> bool:
        """Report whether this response code indicates success."""
        return self == Code.OK

    @property
    def is_retryable(self) -> bool:
        """Report whether this response code should be retried."""
        return self in (Code.UNAVAILABLE, Code.TOO_MANY_REQUESTS)

    @property
    def should_discard(self) -> bool:
        """Report whether the client should discard this command."""
        return self == Code.GONE

    @property
    def needs_refresh(self) -> bool:
        """Report whether the client should refresh its state."""
        return self == Code.CONFLICT
