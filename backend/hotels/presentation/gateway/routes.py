import asyncio
import json
from uuid import UUID

from aiokafka.structs import ConsumerRecord
from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from ...application import auth
from ...config import settings
from ...infrastructure.jsonlog import log
from ..common.lifecycle import draining
from .hub import SESSION_CLOSED, Connection, Hub

router = APIRouter()
hub = Hub()


async def on_message(record: ConsumerRecord) -> None:
    """Every gateway reads the whole topic in its own group and serves only its own connections."""
    event = json.loads(record.value)
    payload = event["payload"]
    if event["type"] == "notification.created":
        delivered = await hub.deliver(payload["user_id"], {"type": "notification", **payload["notification"]})
        log("ws.delivered", position=payload["notification"]["position"], connections=delivered)
    elif event["type"] == "session.closed":
        await hub.close_session(payload["user_id"], UUID(payload["session_id"]))


@router.websocket("/v1/ws")
async def open_channel(socket: WebSocket, ticket: str = "") -> None:
    """Closing before accept() refuses the handshake with 403."""
    if draining.is_set() or socket.headers.get("origin") != settings.client_origin:
        await socket.close(SESSION_CLOSED)
        return
    owner = await auth.redeem_ws_ticket(ticket)
    if owner is None:
        await socket.close(SESSION_CLOSED)
        return

    user_id, session_id = owner
    await socket.accept()
    connection = Connection(user_id, session_id, socket)
    hub.add(connection)
    log("ws.opened", user_id=user_id, connections=len(hub))
    try:
        # Read after hub.add(): a logout between the ticket and hub.add() has not found this connection.
        async with asyncio.timeout(await auth.get_session_seconds_left(session_id)):
            await connection.send({"type": "hello", "gateway": settings.instance})
            while True:
                await socket.receive_text()  # the channel is one-way; reading detects the disconnect
    except TimeoutError:  # the session has ended
        await connection.close(SESSION_CLOSED)
    except WebSocketDisconnect, RuntimeError:
        pass
    finally:
        hub.remove(connection)
        log("ws.closed", user_id=user_id, connections=len(hub))
