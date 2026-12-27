"""Controlled failures: FAULTS=on and the file /faults/<place> kill the process at that place once."""

import contextlib
import os
from pathlib import Path

from ..config import settings
from .jsonlog import log


def fault(place: str) -> None:
    if settings.faults != "on":
        return
    try:
        # Removing the file is atomic: of several processes only one takes the flag.
        (Path(settings.fault_dir) / place).unlink()
    except FileNotFoundError:
        return

    log("fault.hit", place=place)
    _copy_to_container_log(place)
    os._exit(1)


def _copy_to_container_log(place: str) -> None:
    """Ray redirects the stdout of its workers to files; PID 1 still writes to `docker compose logs`."""
    if os.getpid() != 1 and settings.instance.startswith("ray-"):
        with contextlib.suppress(OSError), open("/proc/1/fd/1", "w") as container:
            container.write(
                f'{{"instance": "{settings.instance}", "event": "fault.hit", "place": "{place}"}}\n'
            )
