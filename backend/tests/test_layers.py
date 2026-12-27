"""The dependency rule: domain ← application ← presentation and processes; infrastructure is below."""

import ast
from pathlib import Path

import pytest

import hotels

ROOT = Path(hotels.__file__).parent
ALLOWED = {
    "domain": set(),
    "infrastructure": {"config", "domain"},
    "application": {"config", "domain", "infrastructure"},
    "presentation": {"config", "domain", "infrastructure", "application"},
    "processes": {"config", "infrastructure", "application", "presentation"},
}


def imported_layers(path: Path) -> set[str]:
    package = ("hotels", *path.relative_to(ROOT).parts[:-1])
    layers = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if not isinstance(node, ast.ImportFrom):
            continue
        base = package[: len(package) - node.level + 1] if node.level else ()
        full = (*base, *(node.module or "").split(".")) if node.module else base
        if full[:1] == ("hotels",):
            layers |= {full[1]} if len(full) > 1 else {alias.name for alias in node.names}
    return layers


@pytest.mark.parametrize("layer", ALLOWED)
def test_layer_imports_only_the_layers_below(layer: str) -> None:
    for path in (ROOT / layer).rglob("*.py"):
        forbidden = imported_layers(path) - ALLOWED[layer] - {layer}
        assert not forbidden, f"{path.relative_to(ROOT)} imports {forbidden}"


def test_domain_uses_only_the_standard_library() -> None:
    import sys

    for path in (ROOT / "domain").glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = (
                [alias.name for alias in node.names]
                if isinstance(node, ast.Import)
                else [node.module]
                if isinstance(node, ast.ImportFrom) and not node.level
                else []
            )
            assert all(name.split(".")[0] in sys.stdlib_module_names for name in names), path.name
