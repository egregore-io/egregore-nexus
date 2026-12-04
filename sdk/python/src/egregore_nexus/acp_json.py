"""Lossless ACP envelope admission, not backend method/capability validation.

Raw text is authoritative. Decoded values are immutable, and every numeric token
is a JsonNumber rather than a Python float. No resources are resolved here.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import json
import re
from types import MappingProxyType
from typing import Any

from .errors import ProtocolError

MAX_FRAME_BYTES = 16 * 1024 * 1024
MAX_DEPTH = 128
_NUMBER = re.compile(r'(-?)(0|[1-9][0-9]*)(?:\.([0-9]+))?(?:[eE]([+-]?[0-9]+))?\Z')


class AcpProtocolError(ProtocolError):
    def __init__(self):
        super().__init__('invalid or oversized ACP envelope')


@dataclass(frozen=True, slots=True)
class JsonNumber:
    token: str

    def __post_init__(self):
        if type(self.token) is not str or not _NUMBER.fullmatch(self.token):
            raise ValueError('invalid JSON number token')


@dataclass(frozen=True, slots=True)
class AcpFrame:
    raw: str
    value: Mapping
    kind: str
    id_key: str | None


def _integer(number: JsonNumber) -> str:
    """Canonical signed integer without expanding an untrusted exponent."""
    match = _NUMBER.fullmatch(number.token)
    sign, whole, fraction, exponent = match.groups()
    fraction = fraction or ''
    digits = (whole + fraction).lstrip('0')
    if not digits:
        return '0'
    exponent = exponent or '0'
    exp_digits = exponent.lstrip('+-').lstrip('0')
    if len(exp_digits) > 9:
        raise AcpProtocolError()
    shift = int(('-' if exponent.startswith('-') else '') + (exp_digits or '0')) - len(fraction)
    if shift < 0:
        remove = -shift
        if remove >= len(digits) or digits[-remove:].strip('0'):
            raise AcpProtocolError()
        digits = digits[:-remove]
    elif len(digits) + shift > 19:
        raise AcpProtocolError()
    else:
        digits += '0' * shift
    if len(digits) > 19 or digits > ('9223372036854775808' if sign else '9223372036854775807') and len(digits) == 19:
        raise AcpProtocolError()
    return sign + digits


def id_key(value: Any) -> str:
    if value is None:
        return 'null'
    if type(value) is str:
        return 's:' + value
    if isinstance(value, JsonNumber):
        return 'n:' + _integer(value)
    raise AcpProtocolError()


def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise AcpProtocolError()
        result[key] = value
    return result


def _freeze(value):
    if type(value) is dict:
        return MappingProxyType({_freeze(key): _freeze(item) for key, item in value.items()})
    if type(value) is list:
        return tuple(_freeze(item) for item in value)
    if type(value) is str:
        value.encode('utf-8', errors='strict')
    return value


def _scan(raw):
    depth = 0
    quoted = escaped = False
    for char in raw:
        if quoted:
            if escaped:
                escaped = False
            elif char == '\\':
                escaped = True
            elif char == '"':
                quoted = False
        elif char == '"':
            quoted = True
        elif char in '[{':
            depth += 1
            if depth > MAX_DEPTH:
                raise AcpProtocolError()
        elif char in ']}':
            depth -= 1


def parse_acp(raw: str) -> AcpFrame:
    try:
        if type(raw) is not str or len(raw.encode('utf-8')) > MAX_FRAME_BYTES:
            raise AcpProtocolError()
        _scan(raw)
        def invalid_constant(_):
            raise AcpProtocolError()
        value = _freeze(json.loads(raw, parse_int=JsonNumber, parse_float=JsonNumber,
                                   parse_constant=invalid_constant, object_pairs_hook=_object))
        if not isinstance(value, Mapping) or value.get('jsonrpc') != '2.0':
            raise AcpProtocolError()
        has_id = 'id' in value
        key = id_key(value['id']) if has_id else None
        has_result, has_error = 'result' in value, 'error' in value
        if 'method' in value:
            if type(value['method']) is not str or has_result or has_error:
                raise AcpProtocolError()
            kind = 'request' if has_id else 'notification'
        else:
            if not has_id or has_result == has_error or 'params' in value:
                raise AcpProtocolError()
            kind = 'response'
            if has_error:
                error = value['error']
                if not isinstance(error, Mapping) or type(error.get('message')) is not str or not isinstance(error.get('code'), JsonNumber):
                    raise AcpProtocolError()
                code = int(_integer(error['code']))
                if not -(2 ** 31) <= code < 2 ** 31:
                    raise AcpProtocolError()
        return AcpFrame(raw, value, kind, key)
    except (ValueError, TypeError, UnicodeError, RecursionError, OverflowError):
        raise AcpProtocolError() from None


def encode_json(value: Any) -> str:
    """Convenience construction only. Never use this to forward a received frame.

    Floats are refused; use JsonNumber for an explicit numeric token.
    """
    def encode(item, depth):
        if depth > MAX_DEPTH:
            raise ValueError('JSON nesting exceeds limit')
        if isinstance(item, JsonNumber):
            return item.token
        if item is None:
            return 'null'
        if type(item) is bool:
            return 'true' if item else 'false'
        if type(item) is int:
            return str(item)
        if type(item) is str:
            item.encode('utf-8', errors='strict')
            return json.dumps(item, ensure_ascii=False)
        if isinstance(item, Mapping):
            if any(type(key) is not str for key in item):
                raise TypeError('JSON object keys must be strings')
            return '{' + ','.join(encode(key, depth + 1) + ':' + encode(value, depth + 1) for key, value in item.items()) + '}'
        if type(item) in (tuple, list):
            return '[' + ','.join(encode(value, depth + 1) for value in item) + ']'
        raise TypeError('unsupported lossless JSON value')
    return encode(value, 0)
