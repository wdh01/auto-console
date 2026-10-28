"""Build a self-contained Python + Prefect runtime inside this project.

Copies the *current* CPython installation and the dependency closure of the
packages AutoConsole needs into ``runtime/python``. The result runs on any
Windows x64 machine with no Python and no Prefect installed.

Usage (from the project root, using the interpreter you want to bundle):

    python tools/build_runtime.py            # build / refresh runtime/python
    python tools/build_runtime.py --clean    # wipe runtime/ first
    python tools/build_runtime.py --dry-run  # report only, copy nothing
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import sysconfig
from pathlib import Path

APP_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_DIR = APP_ROOT / "runtime"
TARGET_DIR = RUNTIME_DIR / "python"
MANIFEST = RUNTIME_DIR / "manifest.json"

ROOTS = [
    "prefect",
    "fastapi",
    "uvicorn",
    "websockets",
    "httpx",
    "python-multipart",
    "pip",
    "mss",
    "pillow",
]

# Stdlib trees that only bloat the bundle.
SKIP_LIBS = {
    "test",
    "idlelib",
    "tkinter",
    "turtledemo",
    "distutils",
    "lib2to3",
    "site-packages",
}

SKIP_DIRS = {"__pycache__"}
SKIP_SUFFIXES = {".pyc", ".pyo"}
SKIP_NAMES = {"Thumbs.db"}


def human(size: int) -> str:
    return f"{size / 1024 / 1024:.1f} MB"


def skip_path(path: Path) -> bool:
    if path.name in SKIP_NAMES or path.suffix in SKIP_SUFFIXES:
        return True
    return any(part in SKIP_DIRS for part in path.parts)


def copy_file(src: Path, dst: Path, stats: dict[str, int]) -> None:
    if not src.is_file() or skip_path(src):
        return
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst)
    stats["files"] += 1
    stats["bytes"] += src.stat().st_size


def copy_tree(src: Path, dst: Path, stats: dict[str, int]) -> None:
    if not src.is_dir():
        return
    for root, dirs, files in os.walk(src):
        dirs[:] = [d for d in dirs if d not in SKIP_DIRS]
        rel = Path(root).relative_to(src)
        (dst / rel).mkdir(parents=True, exist_ok=True)
        for name in files:
            copy_file(Path(root) / name, dst / rel / name, stats)


def installed_distributions() -> dict[str, str]:
    from importlib import metadata as md

    found: dict[str, str] = {}
    for dist in md.distributions():
        try:
            name = dist.metadata["Name"]
        except Exception:
            continue
        if name:
            found[canonical(name)] = dist.version or "?"
    return found


def canonical(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name.strip().lower())


def resolve_closure(
    roots: list[str], extras: dict[str, list[str]]
) -> tuple[dict[str, str], list[str]]:
    """Breadth-first walk over distribution metadata.

    Returns ``({canonical_name: version}, warnings)`` for every distribution
    reachable from ``roots``. Optional dependencies that are not installed are
    reported as warnings instead of failing the build.
    """
    from importlib import metadata as md

    available = installed_distributions()
    wanted: dict[str, str] = {}
    active: dict[str, set[str]] = {}
    warnings: list[str] = []
    queue: list[str] = []

    for root in roots:
        key = canonical(root)
        if key not in available:
            raise SystemExit(
                f"error: '{root}' is not installed in {sys.executable}; "
                f"install it first (the runtime bundles what is already present)"
            )
        queue.append(key)

    while queue:
        key = queue.pop()
        extra_set = set(extras.get(key, ()))
        if key in wanted:
            if not extra_set.issubset(active.get(key, set())):
                active.setdefault(key, set()).update(extra_set)
                queue.append(key)
            continue
        wanted[key] = available[key]
        active[key] = extra_set

        try:
            dist = md.distribution(key)
        except Exception as exc:  # pragma: no cover - broken metadata
            warnings.append(f"{key}: cannot read metadata ({exc})")
            continue

        for spec in dist.requires or ():
            try:
                from packaging.requirements import Requirement

                req = Requirement(spec)
            except Exception:
                continue
            name = canonical(req.name)
            if name not in available:
                if req.marker is None or req.marker.evaluate({"extra": ""}):
                    warnings.append(
                        f"{key}: required '{req.name}' is missing - the runtime may not run"
                    )
                continue
            if not _marker_applies(req.marker, extra_set):
                continue
            queue.append(name)

    return wanted, warnings


def _marker_applies(marker: object, extras: set[str]) -> bool:
    if marker is None:
        return True
    if marker.evaluate({"extra": ""}):
        return True
    return any(marker.evaluate({"extra": extra}) for extra in extras)


def copy_interpreter(source_prefix: Path, stats: dict[str, int]) -> None:
    for name in ("python.exe", "pythonw.exe", "python3.dll"):
        copy_file(source_prefix / name, TARGET_DIR / name, stats)
    for item in sorted(source_prefix.iterdir()):
        if item.is_file() and item.suffix in (".dll", ".pyd"):
            copy_file(item, TARGET_DIR / item.name, stats)
    copy_tree(source_prefix / "DLLs", TARGET_DIR / "DLLs", stats)
    lib = source_prefix / "Lib"
    for item in sorted(lib.iterdir()):
        if item.is_dir():
            if item.name in SKIP_LIBS:
                continue
            copy_tree(item, TARGET_DIR / "Lib" / item.name, stats)
        else:
            copy_file(item, TARGET_DIR / "Lib" / item.name, stats)


def site_roots() -> list[Path]:
    """Every site-packages directory this interpreter can import from."""
    import site

    roots: list[Path] = []
    candidates = [
        sysconfig.get_paths()["purelib"],
        sysconfig.get_paths()["platlib"],
    ]
    try:
        candidates.extend(site.getsitepackages())
    except AttributeError:  # pragma: no cover - virtualenv without the helper
        pass
    try:
        candidates.append(site.getusersitepackages())
    except Exception:  # pragma: no cover
        pass
    for item in candidates:
        path = Path(item)
        if path.is_dir() and path not in roots:
            roots.append(path)
    return roots


def copy_packages(closure: dict[str, str], stats: dict[str, int]) -> list[str]:
    from importlib import metadata as md

    roots = site_roots()
    destination = TARGET_DIR / "Lib" / "site-packages"
    missing: list[str] = []
    for key in sorted(closure):
        try:
            dist = md.distribution(key)
        except Exception as exc:  # pragma: no cover
            missing.append(f"{key} ({exc})")
            continue
        copied = 0
        for entry in dist.files or ():
            src = Path(dist.locate_file(entry))
            if not src.is_file():
                continue
            rel = None
            for root in roots:
                try:
                    rel = src.relative_to(root)
                    break
                except ValueError:
                    continue
            if rel is None or rel.parts[0] in SKIP_DIRS:
                continue
            copy_file(src, destination / rel, stats)
            copied += 1
        if copied == 0:
            missing.append(key)
    return missing


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="bundle python + prefect into runtime/python")
    parser.add_argument("--clean", action="store_true", help="delete runtime/ before building")
    parser.add_argument("--dry-run", action="store_true", help="report the closure, copy nothing")
    parser.add_argument(
        "--prefect-extras",
        default="",
        help="comma separated prefect extras to include (e.g. uv)",
    )
    args = parser.parse_args(argv)

    source_prefix = Path(sys.base_prefix)
    if not (source_prefix / "python.exe").is_file():
        print(f"error: {source_prefix} does not look like a CPython install", file=sys.stderr)
        return 2

    extras = {
        "prefect": [e.strip() for e in args.prefect_extras.split(",") if e.strip()],
        "sqlalchemy": ["asyncio"],
    }

    print(f"source interpreter : {source_prefix / 'python.exe'}")
    print(f"source version     : {sys.version.split()[0]} {sysconfig.get_platform()}")
    print(f"target             : {TARGET_DIR}")

    closure, warnings = resolve_closure(ROOTS, extras)
    print(f"dependency closure : {len(closure)} distributions")
    for key in sorted(closure):
        print(f"    {key}=={closure[key]}")
    for note in warnings:
        print(f"  - {note}")

    if args.dry_run:
        return 0

    if args.clean and RUNTIME_DIR.exists():
        print(f"removing {RUNTIME_DIR}")
        shutil.rmtree(RUNTIME_DIR, ignore_errors=True)

    TARGET_DIR.mkdir(parents=True, exist_ok=True)
    stats = {"files": 0, "bytes": 0}
    print("copying interpreter ...")
    copy_interpreter(source_prefix, stats)
    print("copying packages ...")
    empty = copy_packages(closure, stats)
    for name in empty:
        print(f"  ! {name}: no files located")
    print("installing runtime isolation shim ...")
    copy_file(
        APP_ROOT / "tools" / "runtime_sitecustomize.py",
        TARGET_DIR / "Lib" / "site-packages" / "sitecustomize.py",
        stats,
    )
    print("writing pip mirror config ...")
    (TARGET_DIR / "pip.ini").write_text(
        "[global]\nindex-url = https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple\n",
        encoding="utf-8",
    )
    stats["files"] += 1

    manifest = {
        "python": sys.version.split()[0],
        "platform": sysconfig.get_platform(),
        "source_prefix": str(source_prefix),
        "packages": dict(sorted(closure.items())),
        "files": stats["files"],
        "bytes": stats["bytes"],
    }
    RUNTIME_DIR.mkdir(parents=True, exist_ok=True)
    MANIFEST.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    print(f"done: {stats['files']} files, {human(stats['bytes'])}")
    print(f"manifest: {MANIFEST}")

    # Apply AutoConsole's small Prefect patches so a fresh runtime keeps the
    # automation "Run a deployment -> Parameters" field and the UUID/datetime
    # template rendering fix.
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from patch_prefect_runtime import patch_all

    patch_all()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
