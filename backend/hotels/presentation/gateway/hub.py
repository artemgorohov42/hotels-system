"""Connections held by this gateway: user → sessions → sockets."""

import asyncio
from collections import defaultdict
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from fastapi import WebSocket

from ...infrastructure.jsonlog import log

SEND_TIMEOUT_S = 5

SESSION_CLOSED = 1008
SERVICE_RESTART = 1012


@dataclass(eq=False)
class Connection:
    user_id: str
    session_id: UUID
    socket: WebSocket

    async def send(self, frame: dict[str, Any]) -> None:
        """A broken or stuck connection is dropped: the client reads what it missed from the feed."""
        try:
            await asyncio.wait_for(self.socket.send_json(frame), SEND_TIMEOUT_S)
        except Exception as exc:
            log("ws.send_failed", user_id=self.user_id, error=type(exc).__name__)
            await self.close(SERVICE_RESTART)

    async def close(self, code: int) -> None:
        try:
            await asyncio.wait_for(self.socket.close(code), SEND_TIMEOUT_S)
        except Exception as exc:
            log("ws.close_failed", user_id=self.user_id, error=type(exc).__name__)


class Hub:
    def __init__(self) -> None:
        self._by_user: defaultdict[str, set[Connection]] = defaultdict(set)

    def __len__(self) -> int:
        return sum(map(len, self._by_user.values()))

    def add(self, connection: Connection) -> None:
        self._by_user[connection.user_id].add(connection)

    def remove(self, connection: Connection) -> None:
        self._by_user[connection.user_id].discard(connection)
        if not self._by_user[connection.user_id]:
            del self._by_user[connection.user_id]

    async def deliver(self, user_id: str, frame: dict[str, Any]) -> int:
        connections = list(self._by_user.get(user_id, ()))
        await asyncio.gather(*(connection.send(frame) for connection in connections))
        return len(connections)

    async def close_session(self, user_id: str, session_id: UUID) -> None:
        for connection in list(self._by_user.get(user_id, ())):
            if connection.session_id == session_id:
                await connection.close(SESSION_CLOSED)

    async def close_gradually(self, seconds: float) -> None:
        """Spread over time, so the clients do not reconnect to the other gateway all at once."""
        connections = [connection for group in self._by_user.values() for connection in group]
        for connection in connections:
            await connection.close(SERVICE_RESTART)
            await asyncio.sleep(seconds / len(connections))
