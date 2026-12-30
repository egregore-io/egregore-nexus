# Generated from Nexus object declarations. Do not edit.
from dataclasses import dataclass
from ._object import NexusObject

@dataclass(frozen=True)
class Thread(NexusObject):
    name: str

    async def rename(self, newName: str):
        return await self._call("thread.rename.guarded.v1", "thread.rename", { "expectedThreadId": self.id, "name": self.name, "newName": newName })
