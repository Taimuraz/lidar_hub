import asyncio
from typing import Dict
from pydantic import BaseModel

class LidarStatus(BaseModel):
    name: str
    online: bool
    last_seen: float
    data: bytes | None = None
    error: str | None = None

class LidarManager:
    def __init__(self):
        self.lidars: Dict[str, LidarStatus] = {}
        self.lock = asyncio.Lock()

    async def register_lidar(self, name: str):
        async with self.lock:
            self.lidars[name] = LidarStatus(name=name, online=True, last_seen=asyncio.get_event_loop().time())

    async def update_data(self, name: str, data: bytes):
        async with self.lock:
            if name not in self.lidars:
                await self.register_lidar(name)
            self.lidars[name].data = data
            self.lidars[name].online = True
            self.lidars[name].last_seen = asyncio.get_event_loop().time()

    async def set_offline(self, name: str, error: str = None):
        async with self.lock:
            if name in self.lidars:
                self.lidars[name].online = False
                self.lidars[name].error = error

    async def get_status(self):
        async with self.lock:
            return {name: lidar.dict() for name, lidar in self.lidars.items()}
