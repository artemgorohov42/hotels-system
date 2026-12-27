"""Runs inside a container that has `websockets`: connect with a ticket, print every frame.

python - URL ORIGIN SECONDS; the last line is {"closed": code} or {"refused": status}.
"""

import asyncio
import json
import sys

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus


async def main(url: str, origin: str, seconds: float) -> None:
    try:
        async with asyncio.timeout(seconds), connect(url, origin=origin) as socket:
            try:
                async for frame in socket:
                    print(frame, flush=True)
            except ConnectionClosed:
                pass
            print(json.dumps({"closed": socket.close_code}), flush=True)
    except InvalidStatus as refusal:
        print(json.dumps({"refused": refusal.response.status_code}), flush=True)
    except TimeoutError:
        print(json.dumps({"closed": None}), flush=True)


asyncio.run(main(sys.argv[1], sys.argv[2], float(sys.argv[3])))
