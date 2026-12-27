"""Run the experiments against the started system and save what they measured.

python experiments/run.py                  unit tests, contracts and every experiment
python experiments/run.py --list           names, items of the guides and claims
python experiments/run.py web2-race dpc6-failover
"""

import argparse
import json
import subprocess
import sys
import time
import traceback
from datetime import datetime

import dpc  # noqa: F401  registers its experiments
import dpc_coordination  # noqa: F401
import dpc_data  # noqa: F401
import web  # noqa: F401
import web_update  # noqa: F401
from lab import REGISTRY, ROOT, ClaimFailed, Experiment

RESULTS = ROOT / "experiments" / "results"
STATIC_CHECKS = {
    "тести, ruff": ["docker", "compose", "run", "--rm", "--build", "tests"],
    "контракти": [
        "docker", "run", "--rm", "-v", f"{ROOT / 'contracts'}:/spec", "redocly/cli",
        "lint", "--config", "redocly.yaml", "web.openapi.yaml", "dpc.openapi.yaml",
    ],
}  # fmt: skip


def run_static(name: str, command: list[str]) -> bool:
    done = subprocess.run(command, cwd=ROOT, capture_output=True, encoding="utf-8", errors="replace")
    print(f"{'OK  ' if done.returncode == 0 else 'FAIL'} {name}", flush=True)
    if done.returncode:
        print(done.stdout[-2000:], done.stderr[-2000:])
    return done.returncode == 0


def run_one(item: Experiment) -> bool:
    started = time.monotonic()
    try:
        measured, error = item.run(), None
    except ClaimFailed as failure:
        measured, error = {}, str(failure)
    except Exception:
        measured, error = {}, traceback.format_exc()
    seconds = round(time.monotonic() - started, 1)

    print(f"{'FAIL' if error else 'OK  '} {item.name:<20} {seconds:>6} с  {item.claim}", flush=True)
    if error:
        print(f"     {error}", flush=True)
        return False
    report = {
        "items": item.items,
        "claim": item.claim,
        "finished_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "seconds": seconds,
        "measured": measured,
    }
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / f"{item.name}.json"
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")
    return True


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("names", nargs="*", metavar="experiment")
    parser.add_argument("--list", action="store_true")
    args = parser.parse_args()
    if args.list:
        for item in REGISTRY.values():
            print(f"{item.name:<20} {item.items:<16} {item.claim}")
        return 0
    if unknown := set(args.names) - REGISTRY.keys():
        parser.error(f"unknown experiments: {', '.join(sorted(unknown))}")

    ok = [] if args.names else [run_static(*static) for static in STATIC_CHECKS.items()]
    ok += [run_one(REGISTRY[name]) for name in args.names or REGISTRY]
    print(f"\n{sum(ok)} of {len(ok)} confirmed")
    return 0 if all(ok) else 1


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())
