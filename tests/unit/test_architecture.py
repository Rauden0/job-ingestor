import ast
import sys
from pathlib import Path

import pytest

PACKAGE = Path(__file__).parents[2] / "src" / "job_ingestor"
STDLIB = frozenset(sys.stdlib_module_names)
# RE2 stands in for `re` where patterns from source settings meet crawled text (linear time).
STDLIB_EQUIVALENTS = frozenset({"re2"})


def imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        if isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            modules.add(node.module)
    return modules


def layer_violations(layer: str, allowed_layers: tuple[str, ...], stdlib_only: bool) -> list[str]:
    allowed = tuple(f"job_ingestor.{name}" for name in allowed_layers)
    violations = []
    for path in sorted((PACKAGE / layer).rglob("*.py")):
        for module in imported_modules(path):
            if module.startswith(allowed) or module.split(".")[0] in STDLIB | STDLIB_EQUIVALENTS:
                continue
            if not stdlib_only and not module.startswith("job_ingestor"):
                continue
            violations.append(f"{path.relative_to(PACKAGE)} imports {module}")
    return violations


@pytest.mark.parametrize(
    ("layer", "allowed_layers", "stdlib_only"),
    [
        ("domain", ("domain", "log"), True),
        ("application", ("domain", "application", "log"), True),
        ("infrastructure", ("domain", "application", "infrastructure", "log"), False),
    ],
)
def test_layer_imports_point_inwards(
    layer: str, allowed_layers: tuple[str, ...], stdlib_only: bool
) -> None:
    assert layer_violations(layer, allowed_layers, stdlib_only) == []


SOURCE_FILES = sorted([*PACKAGE.rglob("*.py"), *PACKAGE.parents[1].joinpath("tests").rglob("*.py")])


@pytest.mark.parametrize("path", SOURCE_FILES, ids=lambda path: path.name)
def test_file_starts_with_code(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    tree = ast.parse(text)
    assert ast.get_docstring(tree) is None
    assert not text.lstrip().startswith("#")


def test_loggers_come_from_get_logger() -> None:
    offenders = [
        path.name
        for path in PACKAGE.rglob("*.py")
        if "getLogger(" in path.read_text(encoding="utf-8") and path.name != "log.py"
    ]
    assert offenders == []
