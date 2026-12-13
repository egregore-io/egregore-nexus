"""Local invocation hooks. Importing this package starts no worker or client.

Configured entry example::

    from egregore.nexus.hooks import input_hook, output_hook

    @input_hook
    def normalize(event):
        return event.replace_text(event.document['data']['text'].strip())

    @output_hook
    async def observe(event):
        return event.continue_()

Run an installed SDK with a qualified Python executable, isolated import mode,
one absolute script and an explicit configuration generation::

    /ABS/python -I -m egregore.nexus.hooks.runner --script /ABS/hooks.py --generation PIN

Gateway owns this child's stdin/stdout JSONL invocation channel. No callback,
or an explicit continue result, preserves the event. Functions return HookResult,
not network operations. Exceptions yield a secret-free structured failure; they
are never implicitly interpreted as continue. stdout (including native fd 1)
is diagnostic stderr, not protocol output. Gateway bounds and drains diagnostics.
"""

from .events import HookEvent, HookResult
from .policy import (
    BLOCK_LEVELS,
    CAPABILITY_TABLE,
    HOOK_LAYERS,
    HOOK_TIERS,
    KNOWN_HARNESSES,
    ON_FAILURE_MODES,
    HookRegistration,
    HookRegistry,
    HookVerdictReceipt,
    ModelTrafficDecision,
    ProxyHookClient,
    UnsupportedHookCombinationError,
    bus_hook,
    export_hook_manifest,
    get_capabilities,
    hook,
    model_hook,
    supports_hook,
    tool_hook,
    validate_hook_spec,
)

_callbacks = {}


def _register(event, callback):
    if not callable(callback) or event in _callbacks:
        raise ValueError('invalid hook registration')
    _callbacks[event] = callback
    return callback


def input_hook(callback):
    """Register the single local input callback in a configured entry module."""
    return _register('agent.input', callback)


def output_hook(callback):
    """Register the single local output callback in a configured entry module."""
    return _register('agent.output', callback)


__all__ = [
    'HookEvent', 'HookResult', 'input_hook', 'output_hook',
    'BLOCK_LEVELS', 'CAPABILITY_TABLE', 'HOOK_LAYERS', 'HOOK_TIERS',
    'KNOWN_HARNESSES', 'ON_FAILURE_MODES', 'HookRegistration', 'HookRegistry',
    'HookVerdictReceipt', 'ModelTrafficDecision', 'ProxyHookClient',
    'UnsupportedHookCombinationError', 'bus_hook', 'export_hook_manifest',
    'get_capabilities', 'hook', 'model_hook', 'supports_hook', 'tool_hook',
    'validate_hook_spec',
]
