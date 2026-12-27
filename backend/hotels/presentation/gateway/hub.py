"""Connections held by this gateway: user → sessions → sockets."""

import asyncio
from collections import defaultdict
from typing import Any
from uuid import UUID

from fastapi import WebSocket

from ...infrastructure.jsonlog import log

SEND_TIMEOUT_S = 5
QUEUE_SIZE = 256  # more than one read from Kafka (100): the writer may not run in between

SESSION_CLOSED = 1008
SERVICE_RESTART = 1012


class Connection:
    """Has its own queue and writer, so a client that stopped reading delays nobody else.

    `send` and `end` never wait. A broken or stuck connection is dropped: the client reads what it
    missed from the feed.
    """

    def __init__(self, user_id: str, session_id: UUID, socket: WebSocket) -> None:
        self.user_id = user_id
        self.session_id = session_id
        self._socket = socket
        self._frames: asyncio.Queue[dict[str, Any]] = asyncio.Queue(QUEUE_SIZE)
        self._ending: asyncio.Future[int] = asyncio.get_running_loop().create_future()

    def send(self, frame: dict[str, Any]) -> None:
        try:
            self._frames.put_nowait(frame)
        except asyncio.QueueFull:
            self.end(SERVICE_RESTART)

    def end(self, code: int) -> None:
        if not self._ending.done():
            self._ending.set_result(code)

    async def serve(self, seconds: float) -> int | None:
        """Until the session ends in `seconds`, `end` or a failure. Returns the code to close with,
        None if the client has gone itself."""
        reader, writer = asyncio.create_task(self._read()), asyncio.create_task(self._write())
        try:
            done, _ = await asyncio.wait(
                {reader, writer, self._ending}, timeout=seconds, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            reader.cancel()
            writer.cancel()
            await asyncio.gather(reader, writer, return_exceptions=True)
        if reader in done:
            return None
        if self._ending in done:
            return self._ending.result()
        return SERVICE_RESTART if done else SESSION_CLOSED

    async def close(self, code: int) -> None:
        try:
            await asyncio.wait_for(self._socket.close(code), SEND_TIMEOUT_S)
        except Exception as exc:
            log("ws.close_failed", user_id=self.user_id, error=type(exc).__name__)

    async def _read(self) -> None:
        """The channel is one-way; reading only detects the disconnect."""
        while (await self._socket.receive())["type"] != "websocket.disconnect":
            pass

    async def _write(self) -> None:
        while True:
            frame = await self._frames.get()
            try:
                await asyncio.wait_for(self._socket.send_json(frame), SEND_TIMEOUT_S)
            except Exception as exc:
                log("ws.send_failed", user_id=self.user_id, error=type(exc).__name__)
                return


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

    def deliver(self, user_id: str, frame: dict[str, Any]) -> int:
        connections = self._by_user.get(user_id, ())
        for connection in connections:
            connection.send(frame)
        return len(connections)

    def close_session(self, user_id: str, session_id: UUID) -> None:
        for connection in self._by_user.get(user_id, ()):
            if connection.session_id == session_id:
                connection.end(SESSION_CLOSED)

    async def close_gradually(self, seconds: float) -> None:
        """Spread over time, so the clients do not reconnect to the other gateway all at once."""
        connections = [connection for group in self._by_user.values() for connection in group]
        for connection in connections:
            connection.end(SERVICE_RESTART)
            await asyncio.sleep(seconds / len(connections))
