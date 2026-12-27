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


# The two courses share code only through `shared` and `common`: side → sides it may import.
SIDES = {
    "application.shared": set(),
    "application.web": {"application.shared"},
    "application.dpc": {"application.shared"},
    "presentation.common": {"application.shared"},
    "presentation.web": {"presentation.common", "application.shared", "application.web"},
    "presentation.gateway": {"presentation.common", "application.web"},
    "presentation.dpc": {"presentation.common", "application.shared", "application.dpc"},
}


def imported_modules(path: Path) -> set[tuple[str, ...]]:
    """Dotted names below `hotels`; the last part may be a name inside the module."""
    package = ("hotels", *path.relative_to(ROOT).parts[:-1])
    modules = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if not isinstance(node, ast.ImportFrom):
            continue
        base = package[: len(package) - node.level + 1] if node.level else ()
        full = (*base, *(node.module or "").split(".")) if node.module else base
        if full[:1] == ("hotels",):
            modules |= {(*full[1:], alias.name) for alias in node.names}
    return modules


@pytest.mark.parametrize("layer", ALLOWED)
def test_layer_imports_only_the_layers_below(layer: str) -> None:
    for path in (ROOT / layer).rglob("*.py"):
        forbidden = {module[0] for module in imported_modules(path)} - ALLOWED[layer] - {layer}
        assert not forbidden, f"{path.relative_to(ROOT)} imports {forbidden}"


@pytest.mark.parametrize("side", SIDES)
def test_sides_do_not_import_each_other(side: str) -> None:
    paths = list((ROOT / side.replace(".", "/")).rglob("*.py"))
    assert paths
    for path in paths:
        forbidden = {".".join(module[:2]) for module in imported_modules(path)} & SIDES.keys()
        forbidden -= SIDES[side] | {side}
        assert not forbidden, f"{path.relative_to(ROOT)} imports {forbidden}"


def test_every_module_of_the_application_has_a_side() -> None:
    assert [path.name for path in (ROOT / "application").glob("*.py")] == ["__init__.py"]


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
