from __future__ import annotations

import fnmatch
import hashlib
import os
import shutil
import zipfile
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any, Callable, Iterable, Iterator


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso_now() -> str:
    return utcnow().isoformat(timespec="seconds")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path, chunk: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            block = fh.read(chunk)
            if not block:
                break
            digest.update(block)
    return digest.hexdigest()


def normalize_rel(rel: str) -> str:
    rel = (rel or "").replace("\\", "/").strip()
    while rel.startswith("./"):
        rel = rel[2:]
    rel = rel.lstrip("/")
    parts = [p for p in PurePosixPath(rel).parts if p not in ("", ".")]
    if any(p == ".." for p in parts):
        raise ValueError(f"relative path escapes root: {rel!r}")
    return "/".join(parts)


def safe_join(root: Path, rel: str) -> Path:
    rel_norm = normalize_rel(rel)
    root_resolved = Path(root).resolve()
    target = (root_resolved / rel_norm).resolve() if rel_norm else root_resolved
    if target != root_resolved and root_resolved not in target.parents:
        raise ValueError(f"path escapes root: {rel!r}")
    return target


def venv_python_path(project: Path) -> Path | None:
    """Interpreter inside a project-level virtualenv, if it exists."""
    if os.name == "nt":
        candidate = Path(project) / ".venv" / "Scripts" / "python.exe"
    else:
        candidate = Path(project) / ".venv" / "bin" / "python"
    return candidate if candidate.is_file() else None


def is_excluded(rel: str, patterns: Iterable[str]) -> bool:
    rel_norm = rel.replace("\\", "/")
    for pattern in patterns:
        pattern = pattern.replace("\\", "/")
        if not pattern:
            continue
        if fnmatch.fnmatch(rel_norm, pattern):
            return True
        if fnmatch.fnmatch(rel_norm, pattern.rstrip("/") + "/*"):
            return True
        parts = rel_norm.split("/")
        for index in range(1, len(parts)):
            if fnmatch.fnmatch("/".join(parts[:index]), pattern.rstrip("/")):
                return True
    return False


def walk_files(root: Path, excludes: Iterable[str] = ()) -> Iterator[Path]:
    root = Path(root)
    if not root.exists():
        return
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(
            d for d in dirnames if not is_excluded(_join_rel(root, dirpath, d), excludes)
        )
        for filename in sorted(filenames):
            abs_path = Path(dirpath) / filename
            rel = _join_rel(root, dirpath, filename)
            if is_excluded(rel, excludes):
                continue
            if abs_path.is_symlink():
                continue
            yield abs_path


def _join_rel(root: Path, dirpath: str, name: str) -> str:
    return (Path(dirpath) / name).resolve().relative_to(Path(root).resolve()).as_posix()


def manifest_from_dir(root: Path, excludes: Iterable[str] = ()) -> list[dict[str, Any]]:
    root = Path(root)
    entries: list[dict[str, Any]] = []
    for path in walk_files(root, excludes):
        stat = path.stat()
        entries.append(
            {
                "path": path.resolve().relative_to(root.resolve()).as_posix(),
                "size": stat.st_size,
                "sha256": sha256_file(path),
                "mtime": int(stat.st_mtime),
            }
        )
    return entries


def manifest_from_zip(zip_path: Path) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    with zipfile.ZipFile(zip_path) as zf:
        for info in zf.infolist():
            if info.is_dir():
                continue
            rel = normalize_rel(info.filename)
            if not rel:
                continue
            digest = hashlib.sha256()
            with zf.open(info) as fh:
                while True:
                    block = fh.read(1024 * 1024)
                    if not block:
                        break
                    digest.update(block)
            entries.append(
                {
                    "path": rel,
                    "size": info.file_size,
                    "sha256": digest.hexdigest(),
                }
            )
    return entries


def build_zip(
    out_path: Path,
    items: Iterable[tuple[str, Path | bytes]],
    excludes: Iterable[str] = (),
) -> list[dict[str, Any]]:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    entries: list[dict[str, Any]] = []
    with zipfile.ZipFile(out_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for rel, source in items:
            rel_norm = normalize_rel(rel)
            if not rel_norm or is_excluded(rel_norm, excludes):
                continue
            if isinstance(source, (bytes, bytearray)):
                data = bytes(source)
                zf.writestr(rel_norm, data)
                entries.append(
                    {"path": rel_norm, "size": len(data), "sha256": sha256_bytes(data)}
                )
            else:
                path = Path(source)
                arcname = rel_norm if rel_norm != path.name else path.name
                zf.write(path, arcname)
                entries.append(
                    {
                        "path": arcname,
                        "size": path.stat().st_size,
                        "sha256": sha256_file(path),
                    }
                )
    return entries


def zip_from_dir(src: Path, out_path: Path, excludes: Iterable[str] = ()) -> list[dict[str, Any]]:
    src = Path(src)
    items = [(p.resolve().relative_to(src.resolve()).as_posix(), p) for p in walk_files(src, excludes)]
    return build_zip(out_path, items, excludes)


def extract_zip(
    zip_path: Path,
    dest: Path,
    on_file: Callable[[str, Path], None] | None = None,
    cancelled: Callable[[], bool] | None = None,
) -> list[str]:
    dest = Path(dest)
    dest.mkdir(parents=True, exist_ok=True)
    written: list[str] = []
    with zipfile.ZipFile(zip_path) as zf:
        for info in zf.infolist():
            if cancelled is not None and cancelled():
                raise RuntimeError("cancelled")
            if info.is_dir():
                continue
            rel = normalize_rel(info.filename)
            if not rel:
                continue
            target = safe_join(dest, rel)
            target.parent.mkdir(parents=True, exist_ok=True)
            with zf.open(info) as src, open(target, "wb") as dst:
                shutil.copyfileobj(src, dst, 1024 * 1024)
            written.append(rel)
            if on_file is not None:
                on_file(rel, target)
    return written


def sync_files_from_zip(
    zip_path: Path,
    dest: Path,
    manifest: list[dict[str, Any]],
    delete_extra: bool = False,
    excludes: Iterable[str] = (),
    on_file: Callable[[str, Path], None] | None = None,
    cancelled: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    written: list[str] = []
    skipped: list[str] = []
    with zipfile.ZipFile(zip_path) as zf:
        infos = {normalize_rel(i.filename): i for i in zf.infolist() if not i.is_dir()}
    for item in manifest:
        rel = normalize_rel(item["path"])
        if not rel or rel not in infos:
            continue
        if is_excluded(rel, excludes):
            skipped.append(rel)
            continue
        if cancelled is not None and cancelled():
            raise RuntimeError("cancelled")
        target = safe_join(dest, rel)
        if target.exists() and target.is_file() and target.stat().st_size == item["size"]:
            current = sha256_file(target)
            if current == item["sha256"]:
                skipped.append(rel)
                continue
        target.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(zip_path) as zf, zf.open(infos[rel]) as src, open(target, "wb") as dst:
            shutil.copyfileobj(src, dst, 1024 * 1024)
        written.append(rel)
        if on_file is not None:
            on_file(rel, target)

    removed: list[str] = []
    if delete_extra:
        wanted = {normalize_rel(i["path"]) for i in manifest if not is_excluded(i["path"], excludes)}
        dest_resolved = Path(dest).resolve()
        for path in walk_files(dest, excludes):
            rel = path.resolve().relative_to(dest_resolved).as_posix()
            if rel not in wanted:
                if cancelled is not None and cancelled():
                    raise RuntimeError("cancelled")
                try:
                    path.unlink()
                    removed.append(rel)
                except OSError:
                    pass

    return {
        "written": written,
        "skipped": skipped,
        "removed": removed,
        "dest": str(Path(dest).resolve()),
    }


def copy_tree_manifest(manifest: list[dict[str, Any]]) -> dict[str, str]:
    return {item["path"]: item["sha256"] for item in manifest}


def dir_entry(path: Path, name: str) -> dict[str, Any]:
    stat = path.stat()
    return {
        "name": name,
        "is_dir": path.is_dir(),
        "size": 0 if path.is_dir() else stat.st_size,
        "mtime": int(stat.st_mtime),
    }


def guess_text(content: bytes) -> bool:
    if b"\x00" in content[:4096]:
        return False
    try:
        content[:4096].decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def read_text_file(path: Path, max_bytes: int) -> dict[str, Any]:
    size = path.stat().st_size
    with open(path, "rb") as fh:
        data = fh.read(max_bytes + 1)
    truncated = len(data) > max_bytes
    data = data[:max_bytes]
    return {
        "size": size,
        "truncated": truncated,
        "binary": not guess_text(data),
        "content": None if not guess_text(data) else data.decode("utf-8", errors="replace"),
    }