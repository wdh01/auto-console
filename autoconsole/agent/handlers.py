from __future__ import annotations

import asyncio
import contextlib
import os
import shlex
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any, Awaitable, Callable

import httpx

from ..config import DEFAULT_PIP_INDEX_URL, AgentConfig
from ..fsutil import (
    dir_entry,
    iso_now,
    manifest_from_dir,
    normalize_rel,
    read_text_file,
    safe_join,
    sync_files_from_zip,
    venv_python_path,
)
from ..protocol import TaskCancelled
from .prefect_ops import PrefectOps
from .screen import ScreenUnavailable, capture_jpeg, save_jpeg

# Entrypoint loads run in their own process so importing a flow module cannot
# pollute (or crash) the long-lived agent process.
_FLOW_NAME_MARKER = "__AUTOCONSOLE_FLOW_NAME__:"
_LOAD_FLOW_NAME_TIMEOUT = 60
_LOAD_FLOW_NAME_SCRIPT = """
import json
import sys

from prefect.flows import load_flow_from_entrypoint

load_error = None
try:
    flow = load_flow_from_entrypoint(sys.argv[1], use_placeholder_flow=False)
except TypeError:
    # Prefect 2.x does not accept use_placeholder_flow
    flow = load_flow_from_entrypoint(sys.argv[1])
except Exception as exc:
    # Missing project dependencies: keep the real import error, but still try to
    # statically read the decorator name so the deployment gets the right flow.
    load_error = f"{type(exc).__name__}: {exc}"
    flow = None
    try:
        from prefect.flows import safe_load_flow_from_entrypoint

        flow = safe_load_flow_from_entrypoint(sys.argv[1])
    except Exception:
        flow = None
    if flow is None:
        raise

print(sys.argv[2] + json.dumps({"name": flow.name, "warning": load_error}))
"""


class TaskContext:
    def __init__(
        self,
        task_id: str,
        params: dict[str, Any],
        log: Callable[[str, str], None],
        progress: Callable[[Any], None],
        is_cancelled: Callable[[], bool],
    ) -> None:
        self.task_id = task_id
        self.params = params
        self.log = log
        self.progress = progress
        self.is_cancelled = is_cancelled

    def check_cancelled(self) -> None:
        if self.is_cancelled():
            raise TaskCancelled("task cancelled by operator")

    def param(self, name: str, default: Any = None) -> Any:
        value = self.params.get(name, default)
        return default if value is None else value


class TaskHandlers:
    def __init__(self, config: AgentConfig, prefect: PrefectOps) -> None:
        self.config = config
        self.prefect = prefect
        self.registry: dict[str, Callable[[TaskContext], Awaitable[Any]]] = {
            "agent_info": self.agent_info,
            "prefect_info": self.prefect_info,
            "sync_files": self.sync_files,
            "install_deps": self.install_deps,
            "list_projects": self.list_projects,
            "browse_files": self.browse_files,
            "read_file": self.read_file,
            "write_file": self.write_file,
            "list_logs": self.list_logs,
            "read_log": self.read_log,
            "delete_path": self.delete_path,
            "ensure_work_pool": self.ensure_work_pool,
            "start_worker": self.start_worker,
            "stop_worker": self.stop_worker,
            "list_workers": self.list_workers,
            "deploy_flow": self.deploy_flow,
            "undeploy_flow": self.undeploy_flow,
            "pause_deployment": self.pause_deployment,
            "resume_deployment": self.resume_deployment,
            "trigger_deployment": self.trigger_deployment,
            "list_deployments": self.list_deployments,
            "list_flow_runs": self.list_flow_runs,
            "screenshot": self.screenshot,
        }

    def resolve(self, kind: str) -> Callable[[TaskContext], Awaitable[Any]]:
        handler = self.registry.get(kind)
        if handler is None:
            raise KeyError(f"unknown task kind: {kind}")
        return handler

    def path_of(self, rel: str, must_exist: bool = True) -> Path:
        target = safe_join(self.config.work_dir, rel)
        if must_exist and not target.exists():
            raise FileNotFoundError(f"path not found: {rel}")
        return target

    async def agent_info(self, ctx: TaskContext) -> dict[str, Any]:
        info = self.config.to_dict()
        info["server_url"] = self.config.server_url
        info["time"] = iso_now()
        info["projects"] = self._project_names()
        return info

    async def screenshot(self, ctx: TaskContext) -> dict[str, Any]:
        if not self.config.screen_enabled:
            raise RuntimeError("screen capture is disabled in agent.conf")
        monitor = int(ctx.param("monitor") or 0)
        max_width = int(ctx.param("max_width") or self.config.screen_max_width)
        quality = int(ctx.param("quality") or self.config.screen_quality)
        save = bool(ctx.param("save", True))
        inline = bool(ctx.param("inline", False))
        try:
            jpeg, width, height = await asyncio.to_thread(
                capture_jpeg, monitor, max_width, quality
            )
        except ScreenUnavailable as exc:
            raise RuntimeError(str(exc)) from exc
        result: dict[str, Any] = {
            "width": width,
            "height": height,
            "monitor": monitor,
            "size": len(jpeg),
            "saved": None,
        }
        if save:
            path = await asyncio.to_thread(
                save_jpeg, jpeg, f"task-{ctx.task_id}.jpg"
            )
            result["saved"] = str(path)
        if inline:
            import base64

            result["image"] = base64.b64encode(jpeg).decode("ascii")
        ctx.log(f"captured {width}x{height} JPEG ({len(jpeg)} bytes)", "info")
        return result

    async def prefect_info(self, ctx: TaskContext) -> dict[str, Any]:
        result = await self._prefect_call("_a_ping", timeout=30)
        result.update({"runtime": self.prefect.info()})
        return result

    def list_project_names(self) -> list[str]:
        if not self.config.work_dir.exists():
            return []
        return sorted(p.name for p in self.config.work_dir.iterdir() if p.is_dir())

    def _project_names(self) -> list[str]:
        return self.list_project_names()

    async def list_projects(self, ctx: TaskContext) -> dict[str, Any]:
        return {"work_dir": str(self.config.work_dir), "projects": self._project_names()}

    async def sync_files(self, ctx: TaskContext) -> dict[str, Any]:
        artifact_id = str(ctx.param("artifact_id"))
        target_rel = str(ctx.param("target_dir") or "")
        overwrite = str(ctx.param("overwrite") or "merge")
        delete_extra = bool(ctx.param("delete_extra", False)) or overwrite == "replace"
        dest = self.path_of(target_rel, must_exist=False)
        dest.mkdir(parents=True, exist_ok=True)

        ctx.log(f"downloading artifact {artifact_id}", "info")
        zip_path, downloaded = await self._download_artifact(ctx, artifact_id)
        try:
            manifest = list(ctx.param("manifest") or [])
            if not manifest:
                from ..fsutil import manifest_from_zip

                manifest = manifest_from_zip(zip_path)
            ctx.log(
                f"syncing {len(manifest)} files into {dest} (mode={overwrite}, delete_extra={delete_extra})",
                "info",
            )
            total = len(manifest)

            def on_file(rel: str, _path: Path) -> None:
                ctx.progress({"done": True, "current": rel, "total": total})

            result = sync_files_from_zip(
                zip_path,
                dest,
                manifest,
                delete_extra=delete_extra,
                excludes=self.config.excludes,
                on_file=on_file,
                cancelled=ctx.is_cancelled,
            )
        finally:
            with contextlib.suppress(OSError):
                zip_path.unlink()

        ctx.check_cancelled()
        verification = self._verify(dest, manifest)
        ctx.log(
            f"sync finished: {len(result['written'])} written, {len(result['skipped'])} unchanged, "
            f"{len(result['removed'])} removed",
            "info",
        )
        return {
            "dest": str(dest),
            "target_dir": target_rel,
            "written": len(result["written"]),
            "skipped": len(result["skipped"]),
            "removed": result["removed"],
            "downloaded_bytes": downloaded,
            "identical": verification["missing"] == [] and verification["extra"] == [],
            "missing": verification["missing"],
            "extra": verification["extra"],
        }

    def _verify(self, dest: Path, manifest: list[dict[str, Any]]) -> dict[str, Any]:
        from ..fsutil import is_excluded

        wanted = {
            item["path"]: item["sha256"]
            for item in manifest
            if not is_excluded(item["path"], self.config.excludes)
        }
        try:
            actual_entries = manifest_from_dir(dest, self.config.excludes)
        except OSError:
            return {"missing": [], "extra": []}
        actual = {item["path"]: item["sha256"] for item in actual_entries}
        missing = sorted(set(wanted) - set(actual))
        extra = sorted(set(actual) - set(wanted))
        return {"missing": missing, "extra": extra}

    async def install_deps(self, ctx: TaskContext) -> dict[str, Any]:
        project = str(ctx.param("project") or "")
        requirements = str(ctx.param("requirements") or "requirements.txt").strip()
        packages = _as_list(ctx.param("packages"))
        index_url = str(ctx.param("index_url") or self.config.pip_index_url or "").strip()
        extra_args = str(ctx.param("extra_args") or "").strip()
        recreate = bool(ctx.param("recreate", False))
        required = bool(ctx.param("required", False))

        proj_path = self.path_of(project, must_exist=True)
        if not proj_path.is_dir():
            raise NotADirectoryError(f"not a directory: {project}")

        req_path = safe_join(proj_path, requirements) if requirements else None
        has_req = req_path is not None and req_path.is_file()
        if not has_req and not packages:
            if required:
                raise FileNotFoundError(
                    f"neither '{requirements}' nor packages provided in {project}"
                )
            ctx.log(f"no {requirements} and no packages, nothing to install", "info")
            return {
                "project": project,
                "skipped": True,
                "reason": f"no {requirements} and no packages",
            }

        fingerprint = _deps_fingerprint(
            req_path if has_req else None, packages, index_url, extra_args
        )
        venv_dir = proj_path / ".venv"
        stamp_path = venv_dir / "autoconsole-deps.json"
        venv_python = venv_python_path(proj_path)

        if recreate and venv_dir.exists():
            ctx.log(f"removing existing venv {venv_dir}", "info")
            shutil.rmtree(venv_dir, ignore_errors=False)
            venv_python = None

        written_index = _ensure_pip_index(venv_dir, index_url or DEFAULT_PIP_INDEX_URL)
        if written_index:
            ctx.log(f"pip index -> {written_index} ({venv_dir / 'pip.ini'})", "info")

        if venv_python is not None and stamp_path.is_file():
            import json

            try:
                stamp = json.loads(stamp_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                stamp = {}
            if stamp.get("fingerprint") == fingerprint:
                ctx.log("dependencies unchanged, skip install", "info")
                return {
                    "project": project,
                    "skipped": True,
                    "reason": "requirements unchanged",
                    "venv": str(venv_dir),
                    "venv_python": str(venv_python),
                    "fingerprint": fingerprint,
                }

        interpreter = Path(sys.executable)
        created = False
        if venv_python is None:
            if venv_dir.exists():
                ctx.log(f"removing incomplete venv {venv_dir}", "warn")
                shutil.rmtree(venv_dir, ignore_errors=False)
            ctx.log(f"creating venv at {venv_dir} (base: {interpreter})", "info")
            code = await self._run_logged(
                ctx,
                [str(interpreter), "-m", "venv", "--system-site-packages", str(venv_dir)],
                cwd=proj_path,
            )
            if code != 0:
                raise RuntimeError(f"venv creation failed with exit code {code}")
            venv_python = venv_python_path(proj_path)
            created = True
        if venv_python is None:
            raise RuntimeError(
                f"venv python not found under {venv_dir}; pass recreate=true to rebuild"
            )

        written_index = _ensure_pip_index(venv_dir, index_url or DEFAULT_PIP_INDEX_URL)
        if written_index:
            ctx.log(f"pip index -> {written_index} ({venv_dir / 'pip.ini'})", "info")

        cmd = [str(venv_python), "-m", "pip", "install", "--disable-pip-version-check"]
        if has_req:
            cmd += ["-r", str(req_path)]
        cmd += packages
        if index_url:
            cmd += ["--index-url", index_url]
        if extra_args:
            cmd += shlex.split(extra_args)
        ctx.log(f"installing dependencies into {venv_dir}", "info")
        code = await self._run_logged(ctx, cmd, cwd=proj_path)
        if code != 0:
            raise RuntimeError(f"pip install failed with exit code {code}")

        probe = await self._run_logged(
            ctx,
            [str(venv_python), "-c", "import prefect"],
            cwd=proj_path,
            quiet=True,
        )
        if probe != 0:
            ctx.log("warning: bundled prefect is not importable from the venv", "warn")

        import json

        stamp = {
            "fingerprint": fingerprint,
            "requirements": requirements if has_req else None,
            "packages": packages,
            "index_url": index_url,
            "extra_args": extra_args,
            "base_python": str(interpreter),
            "venv_python": str(venv_python),
            "installed_at": iso_now(),
        }
        stamp_path.write_text(
            json.dumps(stamp, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        ctx.log("dependencies ready", "info")
        return {
            "project": project,
            "skipped": False,
            "created": created,
            "venv": str(venv_dir),
            "venv_python": str(venv_python),
            "fingerprint": fingerprint,
            "requirements": requirements if has_req else None,
            "packages": packages,
            "index_url": index_url,
        }

    async def _run_logged(
        self,
        ctx: TaskContext,
        cmd: list[str],
        *,
        cwd: Path,
        quiet: bool = False,
    ) -> int:
        ctx.check_cancelled()
        env = {
            **os.environ,
            "PYTHONUTF8": "1",
            "PYTHONIOENCODING": "utf-8",
            "PIP_DISABLE_PIP_VERSION_CHECK": "1",
        }
        proc = await asyncio.create_subprocess_exec(
            *[str(part) for part in cmd],
            cwd=str(cwd),
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        try:
            while True:
                line = await proc.stdout.readline()
                if not line:
                    break
                text = line.decode("utf-8", errors="replace").rstrip("\r\n")
                if text and not quiet:
                    ctx.log(text, "info")
                if ctx.is_cancelled():
                    with contextlib.suppress(OSError):
                        proc.terminate()
                    raise TaskCancelled("task cancelled by operator")
            return await proc.wait()
        finally:
            if proc.returncode is None:
                with contextlib.suppress(OSError):
                    proc.terminate()


    async def _download_artifact(self, ctx: TaskContext, artifact_id: str) -> tuple[Path, int]:
        url = f"{self.config.server_url}/api/artifacts/{artifact_id}/download"
        params = {"token": self.config.token}
        timeout = httpx.Timeout(connect=20.0, read=600.0, write=60.0, pool=60.0)
        tmp_dir = Path(tempfile.mkdtemp(prefix="autoconsole-dl-"))
        zip_path = tmp_dir / f"{artifact_id}.zip"
        written = 0
        try:
            async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
                async with client.stream("GET", url, params=params) as response:
                    if response.status_code != 200:
                        body = (await response.aread()).decode("utf-8", errors="replace")
                        raise RuntimeError(f"download failed ({response.status_code}): {body[:400]}")
                    with open(zip_path, "wb") as out:
                        async for chunk in response.aiter_bytes(1024 * 512):
                            ctx.check_cancelled()
                            written += len(chunk)
                            if written > self.config.max_upload_bytes:
                                raise RuntimeError("artifact exceeds agent max_upload_bytes")
                            out.write(chunk)
        except Exception:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            raise
        return zip_path, written

    async def browse_files(self, ctx: TaskContext) -> dict[str, Any]:
        rel = str(ctx.param("path") or "")
        target = self.path_of(rel, must_exist=True)
        if not target.is_dir():
            raise NotADirectoryError(f"not a directory: {rel}")
        entries = []
        for child in sorted(target.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower())):
            if child.name in (".prefect",) or child.name.startswith("."):
                if child.name not in (".env", ".envrc", ".gitignore", ".prefectignore"):
                    continue
            entries.append(dir_entry(child, child.name))
        return {
            "path": target.resolve().relative_to(self.config.work_dir.resolve()).as_posix()
            if target.resolve() != self.config.work_dir.resolve()
            else "",
            "absolute": str(target),
            "parent": str(Path(target.resolve().parent)) if target.resolve() != self.config.work_dir.resolve() else None,
            "entries": entries,
        }

    async def read_file(self, ctx: TaskContext) -> dict[str, Any]:
        rel = str(ctx.param("path") or "")
        target = self.path_of(rel, must_exist=True)
        if not target.is_file():
            raise IsADirectoryError(f"not a file: {rel}")
        result = read_text_file(target, self.config.max_preview_bytes)
        result["path"] = rel
        result["absolute"] = str(target)
        return result

    @staticmethod
    def _existing_dir(path: Path) -> Path | None:
        """Return ``path`` if it is a directory, matching case on Linux too."""
        if path.is_dir():
            return path
        parent = path.parent
        wanted = path.name.lower()
        if not parent.is_dir():
            return None
        try:
            children = list(parent.iterdir())
        except OSError:
            return None
        for child in children:
            if child.name.lower() == wanted and child.is_dir():
                return child
        return None

    def resolve_log_dir(self, raw: str) -> Path:
        """Turn ``chuku/``, ``chuku/logs/`` or an absolute path into a dir.

        Project folders keep their logs in ``log`` or ``logs``. When the user
        gives the project name we prefer that sub-folder, but an explicit path
        that already points at a directory still works.
        """
        work_dir = self.config.work_dir.resolve()
        text = str(raw or "").strip().strip('"').strip("'").replace("\\", "/")
        if text:
            candidate = Path(text).expanduser()
            if candidate.is_absolute():
                try:
                    rel = candidate.resolve().relative_to(work_dir).as_posix()
                except ValueError as exc:
                    raise ValueError(f"目录不在工作目录内: {text}") from exc
            else:
                rel = normalize_rel(text)
        else:
            rel = ""
        head, sep, rest = rel.partition("/")
        if sep and head.lower() == work_dir.name.lower():
            rel = rest
        elif not sep and rel.lower() == work_dir.name.lower():
            rel = ""
        base = safe_join(work_dir, rel)
        names = ("logs", "log")
        candidates: list[Path] = []
        if rel and base.name.lower() in names:
            candidates.append(base)
        else:
            candidates.extend(base / name for name in names)
            if rel:
                candidates.append(base)
        for candidate in candidates:
            found = self._existing_dir(candidate)
            if found is not None:
                return found
        tried = ", ".join(str(item) for item in candidates)
        raise FileNotFoundError(f"日志目录不存在: {text or '.'}（已尝试 {tried}）")

    def _rel_to_work(self, path: Path) -> str:
        try:
            return path.resolve().relative_to(self.config.work_dir.resolve()).as_posix()
        except ValueError:
            return str(path)

    async def list_logs(self, ctx: TaskContext) -> dict[str, Any]:
        target = self.resolve_log_dir(str(ctx.param("path") or ""))
        entries: list[dict[str, Any]] = []
        try:
            children = list(target.iterdir())
        except OSError as exc:
            raise RuntimeError(f"无法读取目录 {target}: {exc}") from exc
        for child in children:
            try:
                stat = child.stat()
                is_dir = child.is_dir()
            except OSError:
                continue
            entries.append(
                {
                    "name": child.name,
                    "is_dir": is_dir,
                    "size": 0 if is_dir else stat.st_size,
                    "mtime": int(stat.st_mtime),
                }
            )
        entries.sort(key=lambda item: (not item["is_dir"], -item["mtime"], item["name"].lower()))
        ctx.log(f"listed {len(entries)} entries in {target}", "info")
        return {
            "path": self._rel_to_work(target),
            "absolute": str(target),
            "entries": entries,
        }

    async def read_log(self, ctx: TaskContext) -> dict[str, Any]:
        rel = str(ctx.param("path") or "")
        target = self.path_of(rel, must_exist=True)
        if not target.is_file():
            raise IsADirectoryError(f"not a file: {rel}")
        try:
            limit = max(1, min(int(ctx.param("limit") or 500), 5000))
            offset = max(0, int(ctx.param("offset") or 0))
        except (TypeError, ValueError) as exc:
            raise ValueError("invalid log pagination parameters") from exc
        tail = bool(ctx.param("tail"))
        page = await asyncio.to_thread(_read_log_page, target, offset, limit, tail)
        page["path"] = rel
        page["absolute"] = str(target)
        return page

    async def write_file(self, ctx: TaskContext) -> dict[str, Any]:
        rel = str(ctx.param("path") or "")
        content = str(ctx.param("content") or "")
        append = bool(ctx.param("append", False))
        target = self.path_of(rel, must_exist=False)
        target.parent.mkdir(parents=True, exist_ok=True)
        mode = "a" if append else "w"
        with open(target, mode, encoding="utf-8", newline="") as fh:
            fh.write(content)
        ctx.log(f"wrote {len(content)} chars to {target}", "info")
        return {"path": rel, "size": target.stat().st_size, "absolute": str(target)}

    async def delete_path(self, ctx: TaskContext) -> dict[str, Any]:
        rel = str(ctx.param("path") or "")
        target = self.path_of(rel, must_exist=True)
        work_dir = self.config.work_dir.resolve()
        if target.resolve() == work_dir:
            raise ValueError("refusing to delete the work directory root")
        if target.is_dir():
            shutil.rmtree(target)
            kind = "directory"
        else:
            target.unlink()
            kind = "file"
        ctx.log(f"deleted {kind} {target}", "info")
        return {"path": rel, "kind": kind}

    async def ensure_work_pool(self, ctx: TaskContext) -> dict[str, Any]:
        name = str(ctx.param("pool") or ctx.param("name") or self.config.default_work_pool)
        pool_type = str(ctx.param("pool_type") or "process")
        limit = ctx.param("concurrency_limit")
        return await self._prefect_call(
            "_a_ensure_work_pool",
            name,
            pool_type,
            int(limit) if limit else None,
            timeout=60,
        )

    async def start_worker(self, ctx: TaskContext) -> dict[str, Any]:
        pool = str(ctx.param("pool") or self.config.default_work_pool)
        worker_type = str(ctx.param("worker_type") or self.config.default_worker_type)
        limit = int(ctx.param("limit") or self.config.default_worker_limit or 0)
        name = ctx.param("name")
        ctx.log(f"starting {worker_type} worker for pool '{pool}'", "info")
        return await self._prefect_call("_a_start_worker", pool, worker_type, limit, name, timeout=60)

    async def stop_worker(self, ctx: TaskContext) -> dict[str, Any]:
        pool = str(ctx.param("pool") or self.config.default_work_pool)
        ctx.log(f"stopping worker for pool '{pool}'", "info")
        return await self._prefect_call("_a_stop_worker", pool, timeout=60)

    async def list_workers(self, ctx: TaskContext) -> dict[str, Any]:
        pool = ctx.param("pool")
        result = await self._prefect_call("_a_list_workers", str(pool) if pool else None, timeout=60)
        for line in self.prefect.drain_worker_logs():
            ctx.log(line, "info")
        return result

    async def deploy_flow(self, ctx: TaskContext) -> dict[str, Any]:
        spec = dict(ctx.param("spec") or {})
        work_dir_rel = str(spec.get("project"))
        project_path = self.path_of(work_dir_rel, must_exist=True)
        entrypoint = str(spec.get("entrypoint") or "")
        if not entrypoint:
            raise ValueError("entrypoint is required, e.g. flow.py:my_flow")
        entrypoint_file = entrypoint.rsplit(":", 1)[0]
        if entrypoint_file and not (project_path / entrypoint_file).exists():
            raise FileNotFoundError(
                f"entrypoint file '{entrypoint_file}' not found in {project_path}"
            )
        if venv_python_path(project_path) is None and (
            project_path / "requirements.txt"
        ).is_file():
            ctx.log(
                "note: requirements.txt exists but the project has no .venv; "
                "run the install_deps task so the flow can import its dependencies",
                "warn",
            )
        flow_name = str(spec.get("flow_name") or "")
        deployment_name = str(spec.get("deployment_name") or "")
        flow_name_source = "spec"
        flow_name_warning: str | None = None
        if flow_name:
            ctx.log(f"flow name from spec: {flow_name!r}", "info")
        else:
            fallback = entrypoint.rsplit(":", 1)[-1] or project_path.name
            flow_name, import_error = await self._load_flow_name(
                ctx, project_path, entrypoint
            )
            if flow_name:
                flow_name_source = "decorator"
                ctx.log(f"flow name from @flow decorator: {flow_name!r}", "info")
                if import_error:
                    flow_name_warning = (
                        f"{entrypoint} 无法完整导入，已改用 AST 静态解析 @flow 名称："
                        f"{import_error}。部署后运行前请先执行 install_deps。"
                    )
                    ctx.log(flow_name_warning, "warn")
            else:
                flow_name = fallback
                flow_name_source = "entrypoint"
                flow_name_warning = (
                    f"无法从 {entrypoint} 读取 @flow 名称，已回退为入口函数名 "
                    f"{fallback!r}。先执行 install_deps 安装项目依赖，或在「flow 名」"
                    f"里手动填写。导入错误：{import_error}"
                )
                ctx.log(flow_name_warning, "warn")
        if not deployment_name:
            deployment_name = "default"
        parameters = dict(spec.get("parameters") or {})
        if isinstance(spec.get("parameters_text"), str) and spec["parameters_text"].strip():
            import json

            parsed = json.loads(spec["parameters_text"])
            if not isinstance(parsed, dict):
                raise ValueError("parameters must be a JSON object")
            parameters = parsed
        full_spec = {
            "flow_name": flow_name,
            "deployment_name": deployment_name,
            "work_pool": str(spec.get("work_pool") or self.config.default_work_pool),
            "entrypoint": entrypoint,
            "work_dir": str(project_path),
            "paused": bool(spec.get("paused", False)),
            "tags": _as_list(spec.get("tags")),
            "schedules": _as_list(spec.get("schedules")),
            "parameters": parameters,
            "job_variables": spec.get("job_variables") or {},
            "description": str(spec.get("description") or ""),
        }
        ctx.log(
            f"deploying '{full_spec['flow_name']}/{full_spec['deployment_name']}' "
            f"(entrypoint={entrypoint}, pool={full_spec['work_pool']})",
            "info",
        )
        result = await self._prefect_call("_a_deploy_flow", full_spec, timeout=180)
        ctx.log(
            f"deployment {'created' if result['created'] else 'updated'}: {result['full_name']}",
            "info",
        )
        result["project"] = work_dir_rel
        result["flow_name"] = full_spec["flow_name"]
        result["flow_name_source"] = flow_name_source
        if flow_name_warning:
            result["flow_name_warning"] = flow_name_warning
        return result

    async def _load_flow_name(
        self, ctx: TaskContext, project_path: Path, entrypoint: str
    ) -> tuple[str | None, str | None]:
        """Import the entrypoint in a subprocess and read back the @flow name.

        Deployments are created through the Prefect API, which never executes the
        flow module, so the decorator name would otherwise be lost. Returns
        (name, error): error is the import error when the module could not be
        imported (the name may still come from AST parsing), or the reason the
        name could not be read at all.
        """
        interpreter = venv_python_path(project_path) or Path(sys.executable)
        ctx.log(
            f"loading {entrypoint} with {interpreter} to read @flow name", "info"
        )
        env = {
            **os.environ,
            "PYTHONUTF8": "1",
            "PYTHONIOENCODING": "utf-8",
        }
        # A worker may run the deploy task while another deployment is executing.
        env.pop("PREFECT__FLOW_RUN_ID", None)
        try:
            proc = await asyncio.create_subprocess_exec(
                str(interpreter),
                "-c",
                _LOAD_FLOW_NAME_SCRIPT,
                entrypoint,
                _FLOW_NAME_MARKER,
                cwd=str(project_path),
                env=env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except OSError as exc:
            return None, f"启动解释器失败：{exc}"

        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(), timeout=_LOAD_FLOW_NAME_TIMEOUT
            )
        except asyncio.TimeoutError:
            if proc.returncode is None:
                with contextlib.suppress(OSError):
                    proc.kill()
                with contextlib.suppress(Exception):
                    await proc.wait()
            return None, f"加载超时（{_LOAD_FLOW_NAME_TIMEOUT}s）"
        except BaseException:
            if proc.returncode is None:
                with contextlib.suppress(OSError):
                    proc.kill()
                with contextlib.suppress(Exception):
                    await proc.wait()
            raise

        for line in stdout.decode("utf-8", errors="replace").splitlines():
            if not line.startswith(_FLOW_NAME_MARKER):
                continue
            import json

            try:
                payload = json.loads(line[len(_FLOW_NAME_MARKER) :])
            except ValueError as exc:
                return None, f"无法解析读取结果：{exc}"
            name = str(payload.get("name") or "").strip()
            warning = str(payload.get("warning") or "").strip() or None
            if name:
                return name, warning
            return None, warning or "入口里的 flow 没有名称"
        return None, _flow_name_error(stdout, stderr)

    async def undeploy_flow(self, ctx: TaskContext) -> dict[str, Any]:
        return await self._prefect_call(
            "_a_undeploy_flow", str(ctx.param("full_name") or ctx.param("name")), timeout=60
        )

    async def pause_deployment(self, ctx: TaskContext) -> dict[str, Any]:
        return await self._prefect_call(
            "_a_set_deployment_paused", str(ctx.param("full_name")), True, timeout=60
        )

    async def resume_deployment(self, ctx: TaskContext) -> dict[str, Any]:
        return await self._prefect_call(
            "_a_set_deployment_paused", str(ctx.param("full_name")), False, timeout=60
        )

    async def trigger_deployment(self, ctx: TaskContext) -> dict[str, Any]:
        parameters = ctx.param("parameters") or {}
        if isinstance(ctx.param("parameters_text"), str) and ctx.param("parameters_text", "").strip():
            import json

            parsed = json.loads(str(ctx.param("parameters_text")))
            if isinstance(parsed, dict):
                parameters = parsed
        return await self._prefect_call(
            "_a_trigger_deployment",
            str(ctx.param("full_name")),
            dict(parameters or {}),
            timeout=60,
        )

    async def list_deployments(self, ctx: TaskContext) -> dict[str, Any]:
        pool = ctx.param("work_pool")
        return await self._prefect_call(
            "_a_list_deployments", str(pool) if pool else None, timeout=120
        )

    async def list_flow_runs(self, ctx: TaskContext) -> dict[str, Any]:
        limit = int(ctx.param("limit") or 20)
        deployment = ctx.param("deployment")
        return await self._prefect_call(
            "_a_list_flow_runs",
            limit,
            str(deployment) if deployment else None,
            timeout=120,
        )

    async def _prefect_call(self, name: str, *args: Any, timeout: float = 60.0) -> Any:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            None, lambda: self.prefect.call(name, *args, timeout=timeout)
        )


def _flow_name_error(stdout: bytes, stderr: bytes) -> str:
    """Short, log-friendly reason for why loading the entrypoint failed."""
    text = stderr.decode("utf-8", errors="replace").strip()
    if not text:
        text = stdout.decode("utf-8", errors="replace").strip()
    lines = [line.rstrip() for line in text.splitlines() if line.strip()]
    if not lines:
        return "子进程没有任何输出"
    detail = "\n".join(lines[-15:])
    if len(detail) > 2000:
        detail = "…" + detail[-2000:]
    return detail


def _ensure_pip_index(venv_dir: Path, index_url: str) -> str | None:
    """Write the pip index into <venv>/pip.ini (pip's site config) and return
    the url when the file changed, so manual pip runs inside the venv also use
    the configured mirror."""
    ini = venv_dir / "pip.ini"
    text = f"[global]\nindex-url = {index_url}\n"
    try:
        if ini.is_file() and ini.read_text(encoding="utf-8") == text:
            return None
        ini.write_text(text, encoding="utf-8")
        return index_url
    except OSError:
        return None


def _as_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return [str(item).strip() for item in value if str(item).strip()]
    text = str(value).strip()
    if not text:
        return []
    return [part.strip() for part in text.replace("\n", ",").split(",") if part.strip()]


def _deps_fingerprint(
    req_path: Path | None,
    packages: list[str],
    index_url: str,
    extra_args: str,
) -> str:
    import hashlib

    digest = hashlib.sha256()
    if req_path is not None:
        digest.update(req_path.read_bytes())
    digest.update(b"\0packages\0" + "\0".join(packages).encode("utf-8"))
    digest.update(b"\0index\0" + index_url.encode("utf-8"))
    digest.update(b"\0extra\0" + extra_args.encode("utf-8"))
    digest.update(b"\0python\0" + ".".join(str(v) for v in sys.version_info[:3]).encode())
    return digest.hexdigest()


LOG_PAGE_MAX_BYTES = 4 * 1024 * 1024


def _decode_log_line(raw: bytes) -> str:
    raw = raw.rstrip(b"\r\n")
    for encoding in ("utf-8", "gbk"):
        try:
            return raw.decode(encoding)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def _read_log_page(path: Path, offset: int, limit: int, tail: bool) -> dict[str, Any]:
    """Read a byte-range page of a log without loading the whole file."""
    stat = path.stat()
    size = stat.st_size
    offset = max(0, min(int(offset or 0), size))
    with open(path, "rb") as fh:
        if tail:
            start = max(0, size - LOG_PAGE_MAX_BYTES)
            at_boundary = True
            if start > 0:
                fh.seek(start - 1)
                at_boundary = fh.read(1) == b"\n"
            fh.seek(start)
            data = fh.read()
            raw_lines = data.splitlines(keepends=True)
            if not at_boundary and raw_lines:
                raw_lines = raw_lines[1:]
            if len(raw_lines) > limit:
                raw_lines = raw_lines[-limit:]
            used = b"".join(raw_lines)
            page_offset = size - len(used)
            next_offset = size
        else:
            fh.seek(offset)
            raw_lines = []
            consumed = 0
            while len(raw_lines) < limit and consumed < LOG_PAGE_MAX_BYTES:
                line = fh.readline()
                if not line:
                    break
                raw_lines.append(line)
                consumed += len(line)
            page_offset = offset
            next_offset = offset + consumed
    return {
        "size": size,
        "mtime": int(stat.st_mtime),
        "offset": page_offset,
        "next": next_offset,
        "eof": next_offset >= size,
        "tail": tail,
        "line_count": len(raw_lines),
        "lines": [_decode_log_line(line) for line in raw_lines],
    }
