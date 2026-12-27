"""Steps of the service packages change (lab 6).

python -m hotels service_packages backfill | on | off
"""

import argparse
import asyncio

from ..application.shared import packages
from ..infrastructure import db


async def _run(step: str) -> str:
    await db.open_pool(size=1)
    try:
        if step == "backfill":
            return f"backfilled {await packages.backfill()} bookings"
        await packages.set_enabled(step == "on")
        return f"service packages are {step}"
    finally:
        await db.close_pool()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("step", choices=["backfill", "on", "off"])
    print(asyncio.run(_run(parser.parse_args().step)))
