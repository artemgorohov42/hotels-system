"""Refusals of the business rules. The presentation layer maps each class to an HTTP status."""


class DomainError(Exception):
    def __init__(self, code: str, title: str, detail: str | None = None) -> None:
        super().__init__(title)
        self.code = code
        self.title = title
        self.detail = detail


class NotFound(DomainError):
    """The object does not exist or belongs to somebody else: both look the same."""


class Conflict(DomainError):
    """The request is correct, but the current state does not allow it."""


class InvalidRequest(DomainError):
    """The data breaks a rule regardless of the current state."""


class StaleGeneration(Conflict):
    """The writer is not the registered owner of the role."""
