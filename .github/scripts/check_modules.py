"""
Static checks that every DSI backend / plugin module follows the conventions core.py relies on.
Uses ast only, so no optional backend dependencies need to be installed.

Usage: python check_modules.py backend|plugin
"""
import ast
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / "dsi"

# mirrors Terminal.MODULE_PACKAGES in dsi/core.py
BACKEND_DIRS = ["backend/filesystem", "backend/webserver"]
PLUGIN_DIRS = {"plugin/reader": "add_rows", "plugin/writer": "get_rows"}


def module_files(rel_dir):
    """Top-level .py modules in a package (same set pkgutil.iter_modules finds), excluding __init__.py."""
    return sorted(p for p in (ROOT / rel_dir).glob("*.py") if p.name != "__init__.py")


def find_class(path):
    """Return the class whose lowercase name matches the file name (core.py's lookup convention)."""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name.lower() == path.stem:
            return node
    return None


def class_attr(cls, name):
    """Value node of a class-level `name = ...` or `name: T = ...`, else None."""
    for item in cls.body:
        if isinstance(item, ast.Assign) and any(isinstance(t, ast.Name) and t.id == name for t in item.targets):
            return item.value
        if isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name) and item.target.id == name:
            return item.value
    return None


def methods(cls):
    return {item.name: item for item in cls.body if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))}


def check_backends():
    errors = []
    for rel_dir in BACKEND_DIRS:
        for path in module_files(rel_dir):
            where = path.relative_to(ROOT.parent)
            cls = find_class(path)
            if cls is None:
                errors.append(f"{where}: no class named '{path.stem}' (case-insensitive)")
                continue
            value = class_attr(cls, "read_only")
            if value is None:
                errors.append(f"{where}: {cls.name} must define class variable `read_only = True/False`")
            elif not (isinstance(value, ast.Constant) and isinstance(value.value, bool)):
                errors.append(f"{where}: {cls.name}.read_only must be the literal True or False")
            init = methods(cls).get("__init__")
            if init is None:
                errors.append(f"{where}: {cls.name} must define __init__()")
            elif init.args.kwarg is None:
                errors.append(f"{where}: {cls.name}.__init__() must accept **kwargs")
    return errors


def check_plugins():
    errors = []
    for rel_dir, required in PLUGIN_DIRS.items():
        for path in module_files(rel_dir):
            where = path.relative_to(ROOT.parent)
            cls = find_class(path)
            if cls is None:
                errors.append(f"{where}: no class named '{path.stem}' (case-insensitive)")
                continue
            funcs = methods(cls)
            for name in ("__init__", required):
                if name not in funcs:
                    errors.append(f"{where}: {cls.name} must define {name}()")
            init = funcs.get("__init__")
            if init is not None and init.args.kwarg is None:
                errors.append(f"{where}: {cls.name}.__init__() must accept **kwargs")
    return errors


if __name__ == "__main__":
    checks = {"backend": check_backends, "plugin": check_plugins}
    if len(sys.argv) != 2 or sys.argv[1] not in checks:
        sys.exit(f"usage: {sys.argv[0]} {'|'.join(checks)}")

    errors = checks[sys.argv[1]]()
    for e in errors:
        print(f"::error::{e}")   # GitHub Actions annotation; plain text locally
    if errors:
        sys.exit(1)
    print(f"All {sys.argv[1]} modules OK")