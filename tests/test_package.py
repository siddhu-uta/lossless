"""The published package leaves out the reference fixes and the cheating audit (SPEC §11, v0.11).

An agent that could read its own site-packages must not find the answers there. These
tests check the wheel's exclude list, and that nothing the package ships imports what it
leaves out, at module level, where an installed copy would fail on import.
"""
from __future__ import annotations

import ast
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LEFT_OUT = {"lossless/tasks/reference.py", "lossless/audit"}
LEFT_OUT_MODULES = ("lossless.tasks.reference", "lossless.audit")


def _module_level(tree: ast.Module):
    """Statements that run on import: the body, and the bodies of module-level if/try."""
    todo = list(tree.body)
    while todo:
        node = todo.pop()
        yield node
        if isinstance(node, ast.If | ast.Try):
            for field in ("body", "orelse", "finalbody"):
                todo.extend(getattr(node, field, []))
            for h in getattr(node, "handlers", []):
                todo.extend(h.body)


def _bad_imports(source: str) -> list[str]:
    bad = []
    for node in _module_level(ast.parse(source)):
        names = []
        if isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module:
            names = [node.module] + [f"{node.module}.{a.name}" for a in node.names]
        bad += [n for n in names if n.startswith(LEFT_OUT_MODULES)]
    return bad


def _shipped() -> list[Path]:
    out = []
    for pkg in ("lossless", "lossless_env"):
        for f in (ROOT / pkg).rglob("*.py"):
            rel = f.relative_to(ROOT).as_posix()
            if not any(rel == x or rel.startswith(x + "/") for x in LEFT_OUT):
                out.append(f)
    return out


def test_wheel_excludes_the_answers():
    cfg = tomllib.loads((ROOT / "pyproject.toml").read_text())
    exclude = set(cfg["tool"]["hatch"]["build"]["targets"]["wheel"].get("exclude", []))
    assert LEFT_OUT <= exclude


def test_nothing_shipped_imports_what_is_left_out():
    found = {f.relative_to(ROOT).as_posix(): b for f in _shipped() if (b := _bad_imports(f.read_text()))}
    assert not found, found


def test_the_check_catches_a_package_import():
    assert _bad_imports("from lossless.tasks import reference\n")
    assert _bad_imports("try:\n    import lossless.audit.run\nexcept ImportError:\n    pass\n")
    assert not _bad_imports("def f():\n    from lossless.tasks.reference import REFERENCES\n")
