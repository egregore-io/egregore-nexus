"""Immutable content helpers and the portable nexus.processing/v1 JSON boundary."""

from dataclasses import dataclass
import json
import math
from pathlib import Path
from types import MappingProxyType

PROTOCOL = 'nexus.processing/v1'
MAX_FRAME_BYTES = 8 * 1024 * 1024
FAILURE_CODES = frozenset(('unavailable', 'backpressure', 'invalid_request', 'invalid_result',
                           'identity_mismatch', 'integrity_failure', 'input_rejected'))

_EVENT_KINDS_CONTRACT = json.loads(
    Path(__file__).with_name('recording_event_kinds.v1.json').read_text(encoding='utf-8')
)
_KIND_SPECS = _EVENT_KINDS_CONTRACT['kinds']
RECORDING_EVENT_KINDS = frozenset(_KIND_SPECS.keys())
_EDITABLE_FIELDS = {
    kind: tuple(spec['editableFields'])
    for kind, spec in _KIND_SPECS.items()
}


def _portable(value, depth=0):
    if depth > 64:
        raise ValueError('invalid JSON')
    if value is None or isinstance(value, bool):
        return
    if isinstance(value, str):
        if any(0xd800 <= ord(c) <= 0xdfff for c in value):
            raise ValueError('invalid JSON')
        return
    if type(value) in (int, float):
        if (abs(value) > 9007199254740991 or not math.isfinite(value)
                or (isinstance(value, float) and value == 0 and math.copysign(1, value) < 0)):
            raise ValueError('invalid JSON')
        return
    if type(value) is list:
        for item in value:
            _portable(item, depth + 1)
        return
    if type(value) is dict and all(type(key) is str for key in value):
        for key, item in value.items():
            _portable(key, depth)
            _portable(item, depth + 1)
        return
    raise ValueError('invalid JSON')


def encode_frame(value):
    _portable(value)
    frame = (json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False) + '\n').encode('utf-8')
    if len(frame) > MAX_FRAME_BYTES:
        raise ValueError('invalid JSON')
    return frame


def _keys(value, required, optional=()):
    if type(value) is not dict or not set(required) <= value.keys() or value.keys() - set(required) - set(optional):
        raise ValueError('invalid schema')


def _token(value, maximum=4096):
    if (type(value) is not str or not value.strip() or len(value.encode('utf-8')) > maximum
            or any(ord(c) < 32 or 127 <= ord(c) <= 159 for c in value)):
        raise ValueError('invalid token')


def parse_request(request):
    encode_frame(request)
    _keys(request, ('protocol', 'requestId', 'invocationId', 'generation', 'event', 'binding', 'document'))
    if request['protocol'] != PROTOCOL:
        raise ValueError('invalid protocol')
    for field in ('requestId', 'invocationId', 'generation'):
        _token(request[field])
    binding = request['binding']
    _keys(binding, ('agentId', 'runtimeId', 'sessionId'))
    for value in binding.values():
        _token(value)
    document = request['document']
    _keys(document, ('kind', 'data'), ('purpose',))
    data = document['data']
    if type(data) is not dict:
        raise ValueError('invalid document')
    kind = document['kind']
    spec = _KIND_SPECS.get(kind) if type(kind) is str else None
    if spec is None:
        raise ValueError('invalid kind')
    if request['event'] == 'agent.input':
        if not spec['allowedInInput'] or document.get('purpose') not in ('prompt', 'bus_delivery', 'initial_prompt'):
            raise ValueError('invalid input')
    elif request['event'] != 'agent.output' or 'purpose' in document:
        raise ValueError('invalid output')
    shape = spec['shape']
    if shape == 'text':
        if type(data.get('text')) is not str:
            raise ValueError('invalid text')
    elif shape == 'tool_call':
        # Provider metadata is not a Nexus authority token; partial updates need no tool.
        if type(data.get('id')) is not str or ('tool' in data and type(data['tool']) is not str):
            raise ValueError('invalid tool')
    elif shape == 'plan':
        if (not ('text' in data or 'entries' in data)
                or ('text' in data and type(data['text']) is not str)
                or ('entries' in data and type(data['entries']) is not list)):
            raise ValueError('invalid content')
    elif shape == 'commands':
        if type(data.get('commands')) is not list:
            raise ValueError('invalid content')
    elif shape == 'compaction':
        # T-395 keyed compaction lifecycle, read-only like turn_end.
        if (type(data.get('operationId')) is not str or not data['operationId']
                or type(data.get('phase')) is not str
                or data['phase'] not in ('started', 'ended', 'cleared')):
            raise ValueError('invalid content')
    elif shape != 'readonly_freeform':
        raise ValueError('invalid kind')
    return request


def _freeze(value):
    if type(value) is dict:
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if type(value) is list:
        return tuple(_freeze(item) for item in value)
    return value


def _thaw(value):
    if isinstance(value, MappingProxyType):
        return {key: _thaw(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_thaw(item) for item in value]
    return value


def _same_json(left, right):
    # Python equality conflates True and 1. Portable JSON does not; binary64
    # numeric spellings such as 1 and 1.0, however, denote the same value.
    if type(left) in (int, float) and type(right) in (int, float):
        return left == right
    if type(left) is not type(right):
        return False
    if type(left) is dict:
        return left.keys() == right.keys() and all(_same_json(left[key], right[key]) for key in left)
    if type(left) is list:
        return len(left) == len(right) and all(_same_json(a, b) for a, b in zip(left, right))
    return left == right


@dataclass(frozen=True)
class HookResult:
    """An immutable result. Gateway independently checks content authority."""
    _value: object

    def __post_init__(self):
        object.__setattr__(self, '_value', _freeze(_thaw(self._value)))

    def to_wire(self):
        return _thaw(self._value)


@dataclass(frozen=True)
class HookEvent:
    protocol: str
    request_id: str
    invocation_id: str
    generation: str
    event: str
    binding: object
    document: object

    def __post_init__(self):
        object.__setattr__(self, 'binding', _freeze(self.binding))
        object.__setattr__(self, 'document', _freeze(self.document))

    @classmethod
    def from_request(cls, request):
        parse_request(request)
        return cls(request['protocol'], request['requestId'], request['invocationId'], request['generation'],
                   request['event'], _freeze(request['binding']), _freeze(request['document']))

    def continue_(self):
        return HookResult({'action': 'continue'})

    def replace_text(self, text):
        if ('text' not in _EDITABLE_FIELDS.get(self.document['kind'], ())
                or 'text' not in self.document['data'] or type(text) is not str):
            raise ValueError('invalid replacement')
        document = _thaw(self.document)
        document['data']['text'] = text
        encode_frame(document)
        return HookResult({'action': 'replace', 'document': document})

    def reject_input(self, reason):
        if self.event != 'agent.input':
            raise ValueError('invalid rejection')
        _token(reason, 256)
        return HookResult({'action': 'reject_input', 'reason': reason})
