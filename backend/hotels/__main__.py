"""python -m hotels <process>, for example `python -m hotels web_api`; the list is in processes/.

Having one entry point named `__main__` also matters for lab 2: multiprocessing does not import it
again in every computing process.
"""

import sys
from importlib import import_module
from pkgutil import iter_modules

from . import processes

names = [module.name for module in iter_modules(processes.__path__) if module.name[0] != "_"]

if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in names:
        sys.exit(f"usage: python -m hotels <process> [options], processes: {', '.join(names)}")
    import_module(f".processes.{sys.argv.pop(1)}", __package__).main()
