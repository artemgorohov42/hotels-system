"""One JSON object per line in stdout."""

import json
import sys
from datetime import UTC, datetime

from ..config import settings


def log(event: str, **fields: object) -> None:
    line = {
        "time": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "instance": settings.instance,
        "event": event,
        **fields,
    }
    sys.stdout.write(json.dumps(line, ensure_ascii=False, default=str) + "\n")
    sys.stdout.flush()
