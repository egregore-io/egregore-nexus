"""Objects bind to one transport and one immutable target."""
from dataclasses import dataclass
from typing import Protocol


class CommandBinding(Protocol):
    async def command(self, capability: str, method: str, target: str, params: dict[str, str]): ...


@dataclass(frozen=True)
class NexusObject:
    _binding: CommandBinding
    id: str

    async def _call(self, capability, method, params):
        for key, value in params.items():
            if not isinstance(value, str) or not value.strip() or len(value) > 1024:
                raise ValueError(f"{method}: invalid {key}")
        return await self._binding.command(capability, method, self.id, params)
