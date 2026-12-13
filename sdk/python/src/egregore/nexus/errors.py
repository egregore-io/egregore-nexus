"""Dependency-free errors shared by the HTTP reader and ACP transport."""


class NexusError(Exception):
    """Base class for explicit SDK outcomes."""


class ProtocolError(NexusError):
    """The server did not prove the requested source or valid schema."""


class TransportError(NexusError):
    """The bounded transport failed; operation-specific retry policy applies."""
