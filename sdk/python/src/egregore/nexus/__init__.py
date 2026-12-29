"""Gateway-only Nexus SDK, independent of recorders and native databases."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._nexus import Nexus, NexusConfigError, nexus
    from .messaging import Messaging
    from .bus import Bus
    from .agents import Agents
    from .inbox import Inbox
    from .notifications import Notifications
    from .job_runner import (
        DEFAULT_BACKOFF_MS, DEFAULT_MAX_FAILURES, FileJobStateStore, JobContext,
        JobRunner, JobSpec, MemoryJobStateStore, create_job_runner, define_job,
        make_job_idempotency_key, verbatim_error_text,
    )
    from .identities import BoundIdentities, Identities, IdentityError, bind_identities
    from .acp_client import AcpAuth, AcpClient
    from .acp_json import AcpFrame, JsonNumber, AcpProtocolError
    from .acp_channel import AcpChannel, AcpRemoteError, AcpClosedError, AcpCapacityError, AcpIncompleteCloseError, AcpCloseError
    from .acp_transport import AcpFeatureError
    from .acp_extensions import NEXUS_SESSION_METHODS, NexusReception, NexusRequestSettled, nexus_extensions, nexus_session_event
    from .acp import AcpError, SessionAcp
    from .mcp import Mcp, McpError, McpProviderError, ToolContext
    from .im import ImAdapter, ImAdapterContext, DeliveryOutcome, receipt as im_receipt, retry as im_retry, uncertain as im_uncertain, reject as im_reject
    from .program import (
        DaemonIpcStructuredError, GatewayToken, OperatorSessionLockedError, ProgramIdentity,
        ProgramIdentityError, canonical_target_digest, clear_program_cache, connect_program,
        connect_program_sync, discover_operator_signer_socket, encode_operator_proof,
        sign_operator_action, sign_operator_action_proof, sign_operator_action_proof_sync,
        sign_operator_action_sync,
    )
    from .reader import (
        BufferLimitError, Client, Delivery, EventStream, GatewayError, NexusError,
        ProtocolError, RetryPolicy, StreamGap, StreamLimits, StreamRemoteError,
        StreamSource, TransportError,
    )

__all__ = [
    "Nexus", "NexusConfigError", "nexus", "Messaging", "Bus", "Agents", "Inbox", "Notifications",
    "DEFAULT_BACKOFF_MS", "DEFAULT_MAX_FAILURES", "FileJobStateStore", "JobContext",
    "JobRunner", "JobSpec", "MemoryJobStateStore", "create_job_runner", "define_job",
    "make_job_idempotency_key", "verbatim_error_text",
    "BoundIdentities", "Identities", "IdentityError", "bind_identities",
    "AcpAuth", "AcpClient",
    "AcpChannel", "AcpFrame", "JsonNumber", "AcpProtocolError", "AcpRemoteError",
    "AcpClosedError", "AcpCapacityError", "AcpIncompleteCloseError", "AcpCloseError", "AcpFeatureError",
    "NEXUS_SESSION_METHODS", "NexusReception", "NexusRequestSettled", "nexus_extensions", "nexus_session_event",
    "AcpError", "SessionAcp",
    "Mcp", "McpError", "McpProviderError", "ToolContext",
    "ImAdapter", "ImAdapterContext", "DeliveryOutcome", "im_receipt", "im_retry", "im_uncertain", "im_reject",
    "DaemonIpcStructuredError", "GatewayToken", "OperatorSessionLockedError", "ProgramIdentity",
    "ProgramIdentityError", "canonical_target_digest", "clear_program_cache", "connect_program",
    "connect_program_sync", "discover_operator_signer_socket", "encode_operator_proof",
    "sign_operator_action", "sign_operator_action_proof", "sign_operator_action_proof_sync",
    "sign_operator_action_sync",
    "BufferLimitError", "Client", "Delivery", "EventStream", "GatewayError", "NexusError",
    "ProtocolError", "RetryPolicy", "StreamGap", "StreamLimits", "StreamRemoteError",
    "StreamSource", "TransportError",
]


def __getattr__(name):
    # Hooks remain usable with only the Python standard library. Existing reader
    # imports keep the same public classes without constructing a Client.
    if name not in __all__:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
    if name in ("Nexus", "NexusConfigError", "nexus"):
        from . import _nexus
        value = getattr(_nexus, name)
    elif name == "Bus":
        from .bus import Bus
        value = Bus
    elif name == "Messaging":
        from .messaging import Messaging
        value = Messaging
    elif name == "Agents":
        from .agents import Agents
        value = Agents
    elif name == "Inbox":
        from .inbox import Inbox
        value = Inbox
    elif name == "Notifications":
        from .notifications import Notifications
        value = Notifications
    elif name in (
        "DEFAULT_BACKOFF_MS", "DEFAULT_MAX_FAILURES", "FileJobStateStore", "JobContext",
        "JobRunner", "JobSpec", "MemoryJobStateStore", "create_job_runner", "define_job",
        "make_job_idempotency_key", "verbatim_error_text",
    ):
        from . import job_runner
        value = getattr(job_runner, name)
    elif name in ("BoundIdentities", "Identities", "IdentityError", "bind_identities"):
        from . import identities
        value = getattr(identities, name)
    elif name in ("NexusError", "ProtocolError", "TransportError"):
        from . import errors
        value = getattr(errors, name)
    elif name in ("AcpAuth", "AcpClient"):
        from . import acp_client
        value = getattr(acp_client, name)
    elif name in ("AcpFrame", "JsonNumber", "AcpProtocolError"):
        from . import acp_json
        value = getattr(acp_json, name)
    elif name == "AcpFeatureError":
        from .acp_transport import AcpFeatureError
        value = AcpFeatureError
    elif name in ("AcpChannel", "AcpRemoteError", "AcpClosedError", "AcpCapacityError", "AcpIncompleteCloseError", "AcpCloseError"):
        from . import acp_channel
        value = getattr(acp_channel, name)
    elif name in ("NEXUS_SESSION_METHODS", "NexusReception", "NexusRequestSettled", "nexus_extensions", "nexus_session_event"):
        from . import acp_extensions
        value = getattr(acp_extensions, name)
    elif name in ("Mcp", "McpError", "McpProviderError", "ToolContext"):
        from . import mcp
        value = getattr(mcp, name)
    elif name in ("ImAdapter", "ImAdapterContext", "DeliveryOutcome"):
        from . import im
        value = getattr(im, name)
    elif name in ("im_receipt", "im_retry", "im_uncertain", "im_reject"):
        from . import im
        value = getattr(im, name[3:])
    elif name in ("AcpError", "SessionAcp"):
        from . import acp
        value = getattr(acp, name)
    elif name in (
        "DaemonIpcStructuredError", "GatewayToken", "OperatorSessionLockedError", "ProgramIdentity",
        "ProgramIdentityError", "canonical_target_digest", "clear_program_cache", "connect_program",
        "connect_program_sync", "discover_operator_signer_socket", "encode_operator_proof",
        "sign_operator_action", "sign_operator_action_proof", "sign_operator_action_proof_sync",
        "sign_operator_action_sync",
    ):
        from . import program
        value = getattr(program, name)
    else:
        from . import reader
        value = getattr(reader, name)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))
