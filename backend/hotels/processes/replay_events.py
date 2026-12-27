"""Send a JSONL file with events to Kafka in the order of its lines.

python -m hotels replay_events /data/events/normal.jsonl [--topic stay-events] [--pace-ms 0]
"""

import argparse
import asyncio
import json
from pathlib import Path

from ..config import settings
from ..infrastructure import kafka


async def replay(lines: list[str], topic: str, pace_ms: float) -> None:
    async with kafka.producer() as producer:
        for line in lines:
            await producer.send(topic, key=json.loads(line)["hotel_id"].encode(), value=line.encode())
            if pace_ms:
                await asyncio.sleep(pace_ms / 1000)
        await producer.flush()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    parser.add_argument("--topic", default=settings.events_topic)
    parser.add_argument("--pace-ms", type=float, default=0)
    args = parser.parse_args()
    lines = args.file.read_text(encoding="utf-8").splitlines()
    asyncio.run(replay(lines, args.topic, args.pace_ms))
    print(f"sent {len(lines)} events to {args.topic}")
