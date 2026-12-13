"""Explicit, bounded operator policy; no defaults that opt agents in."""
from dataclasses import dataclass
import re


def integer(value, low, high, field):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f'{field} must be an integer in {low}..{high}')
    return value


@dataclass(frozen=True)
class Policy:
    agent_id: str
    action: str
    restart_window_seconds: int
    attempt_cap: int
    backoff_seconds: int
    memory_max_mib: int | None = None


@dataclass(frozen=True)
class Config:
    agents: tuple[Policy, ...]
    poll_seconds: int = 10

    @classmethod
    def parse(cls, document):
        if type(document) is not dict or set(document) - {'agents', 'poll_seconds'}:
            raise ValueError('configuration must contain only agents and poll_seconds')
        rows = document.get('agents')
        if type(rows) is not list or len(rows) > 128:
            raise ValueError('agents must be an explicit list of at most 128 policies')
        policies, ids = [], set()
        required = {'agent_id', 'action', 'restart_window_seconds', 'attempt_cap', 'backoff_seconds'}
        for row in rows:
            if type(row) is not dict or not required <= row.keys() or row.keys() - required - {'memory_max_mib'}:
                raise ValueError('each agent requires an explicit action and restart budget')
            agent_id = row['agent_id']
            if type(agent_id) is not str or not re.fullmatch(r'a_[a-zA-Z0-9_-]{1,254}', agent_id) or agent_id in ids:
                raise ValueError('agent_id must be a unique stable a_* identifier')
            ids.add(agent_id)
            if row['action'] not in ('recover', 'notify'):
                raise ValueError('action must be recover or notify')
            for field, low, high in (('restart_window_seconds', 1, 86400), ('attempt_cap', 1, 100), ('backoff_seconds', 1, 3600)):
                integer(row[field], low, high, field)
            if 'memory_max_mib' in row:
                integer(row['memory_max_mib'], 128, 1048576, 'memory_max_mib')
            policies.append(Policy(**row))
        return cls(tuple(policies), integer(document.get('poll_seconds', 10), 1, 3600, 'poll_seconds'))
