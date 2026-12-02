from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shlex
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any, Callable

from ..config import AgentConfig
from ..fsutil import iso_now, venv_python_path

WORKER_CLASSES: dict[str, str] = {
    "process": "prefect.workers.process:ProcessWorker",
    "docker": "prefect.workers.docker:DockerWorker",
    "kubernetes": "prefect.workers.kubernetes:KubernetesWorker",
}

# Prefect 只在使用 prefect deploy / flow.deploy() 时才会把 flow 函数签名写进
# deployment；直接走 REST API 建 deployment 时 schema 默认为空。这里在部署前
# 用项目自己的解释器导入 flow，读取参数 schema，再随 deployment 一起提交。
FLOW_SCHEMA_SCRIPT = """
import importlib
import json
import sys

entrypoint = sys.argv[1]
module_part, _, attr = entrypoint.partition(":")
if not attr:
    raise SystemExit("entrypoint must be like module.py:flow_name")
if module_part.endswith(".py"):
    module_part = module_part[:-3]
module_name = module_part.replace("\\\\", ".").replace("/", ".")
module = importlib.import_module(module_name)
flow = getattr(module, attr)
schema = flow.parameters
if hasattr(schema, "model_dump"):
    schema = schema.model_dump(mode="json")
sys.stdout.write("__PREFECT_SCHEMA__" + json.dumps(schema, ensure_ascii=False))
"""
SCHEMA_MARKER = "__PREFECT_SCHEMA__"


class PrefectUnavailable(RuntimeError):
    pass


NOT_FOUND_ERRORS = ("ObjectNotFound", "NotFound")
LIST_PAGE_LIMIT = 200


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    isoformat = getattr(value, "isoformat", None)
    return isoformat() if callable(isoformat) else str(value)


def _seconds(value: Any) -> float | None:
    if value is None:
        return None
    return round(value.total_seconds(), 3)


async def fetch_all(client: Any, method_name: str, **kwargs: Any) -> list[Any]:
    method = getattr(client, method_name)
    items: list[Any] = []
    offset = 0
    while True:
        page = await method(limit=LIST_PAGE_LIMIT, offset=offset, **kwargs)
        items.extend(page)
        if len(page) < LIST_PAGE_LIMIT:
            return items
        offset += len(page)


def is_not_found(exc: BaseException) -> bool:
    if type(exc).__name__ in NOT_FOUND_ERRORS:
        return True
    status = getattr(exc, "status_code", None)
    if status is None:
        response = getattr(exc, "response", None)
        status = getattr(response, "status_code", None)
    return status == 404


def load_worker_class(worker_type: str) -> Any:
    target = WORKER_CLASSES.get(worker_type)
    if target is None:
        module_path, _, attr = worker_type.partition(":")
        target = f"{module_path}:{attr or module_path.rsplit('.', 1)[-1]}"
    module_path, _, attr = target.partition(":")
    import importlib

    module = importlib.import_module(module_path)
    return getattr(module, attr)


class WorkerHandle:
    def __init__(self, pool: str, worker_type: str, name: str) -> None:
        self.pool = pool
        self.worker_type = worker_type
        self.name = name
        self.started_at = iso_now()
        self.worker: Any = None
        self.task: asyncio.Task[Any] | None = None
        self.logs: list[str] = []

    def to_dict(self) -> dict[str, Any]:
        return {
            "pool": self.pool,
            "type": self.worker_type,
            "name": self.name,
            "started_at": self.started_at,
            "running": bool(self.task and not self.task.done()),
        }


class PrefectOps:
    def __init__(
        self,
        config: AgentConfig,
        printer: Callable[[str, str], None] | None = None,
    ) -> None:
        self.config = config
        self._printer = printer or (lambda stream, text: None)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()
        self._error: BaseException | None = None
        self._workers: dict[str, WorkerHandle] = {}
        self._lock = threading.Lock()

    def log(self, text: str, stream: str = "info") -> None:
        self._printer(stream, text)

    def _emit(self, stream: str, text: str) -> None:
        self.log(f"[prefect] {text}", stream)

    def start(self, timeout: float = 30.0) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._thread_main, name="prefect-ops", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout):
            raise PrefectUnavailable("prefect thread failed to start in time")
        if self._error is not None:
            raise PrefectUnavailable(str(self._error))

    def _thread_main(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._loop = loop
        try:
            self._apply_env()
            import prefect  # noqa: F401
            from prefect.client.orchestration import get_client  # noqa: F401
        except Exception as exc:  # pragma: no cover - import guard
            self._error = exc
            self._ready.set()
            with contextlib.suppress(Exception):
                loop.close()
            return
        self._ready.set()
        try:
            loop.run_forever()
        finally:
            with contextlib.suppress(Exception):
                loop.run_until_complete(self._stop_all_async())
                loop.close()

    def _apply_env(self) -> None:
        import os

        if self.config.prefect_api_url:
            os.environ["PREFECT_API_URL"] = self.config.prefect_api_url
        if self.config.prefect_api_key:
            os.environ["PREFECT_API_KEY"] = self.config.prefect_api_key
        if self.config.prefect_profile:
            os.environ["PREFECT_PROFILE"] = self.config.prefect_profile
        for key, value in (self.config.prefect_extra_env or {}).items():
            os.environ[str(key)] = str(value)

    def stop(self) -> None:
        loop = self._loop
        if loop is None:
            return
        with contextlib.suppress(Exception):
            loop.call_soon_threadsafe(loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=10)
        self._thread = None
        self._loop = None

    def _submit(self, coro: Any, timeout: float | None = 120.0) -> Any:
        loop = self._loop
        if loop is None or loop.is_closed():
            raise PrefectUnavailable("prefect runtime is not running")
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        return future.result(timeout=timeout)

    def submit_background(self, coro: Any) -> None:
        loop = self._loop
        if loop is None or loop.is_closed():
            coro.close()
            raise PrefectUnavailable("prefect runtime is not running")
        asyncio.run_coroutine_threadsafe(coro, loop)

    def call(self, name: str, *args: Any, timeout: float | None = 120.0, **kwargs: Any) -> Any:
        method = getattr(self, name, None)
        if method is None or not name.startswith("_a_"):
            raise PrefectUnavailable(f"unsupported operation: {name}")
        return self._submit(method(*args, **kwargs), timeout=timeout)

    async def _stop_all_async(self) -> None:
        for handle in list(self._workers.values()):
            await self._stop_worker_async(handle)
        self._workers.clear()

    def info(self) -> dict[str, Any]:
        return {
            "prefect_version": self.prefect_version(),
            "api_url": self.api_url(),
            "work_dir": str(self.config.work_dir),
            "default_work_pool": self.config.default_work_pool,
            "local_workers": self.local_workers(),
        }

    def prefect_version(self) -> str:
        try:
            import prefect

            return getattr(prefect, "__version__", "unknown")
        except Exception:
            return "unavailable"

    def api_url(self) -> str:
        try:
            from prefect.settings import PREFECT_API_URL

            return str(PREFECT_API_URL.value())
        except Exception:
            return self.config.prefect_api_url or "http://127.0.0.1:4200/api"

    def local_workers(self) -> list[dict[str, Any]]:
        return [handle.to_dict() for handle in self._workers.values()]

    async def _a_ping(self) -> dict[str, Any]:
        from prefect.client.orchestration import get_client

        async with get_client() as client:
            pools = await client.read_work_pools()
        return {
            "api_url": self.api_url(),
            "work_pools": [p.name for p in pools],
            "checked_at": iso_now(),
        }

    async def _a_ensure_work_pool(
        self,
        name: str,
        pool_type: str = "process",
        concurrency_limit: int | None = None,
    ) -> dict[str, Any]:
        from prefect.client.orchestration import get_client
        from prefect.client.schemas.actions import WorkPoolCreate

        async with get_client() as client:
            try:
                pool = await client.read_work_pool(name)
                created = False
            except Exception as exc:
                if not is_not_found(exc):
                    raise
                payload = WorkPoolCreate(name=name, type=pool_type)
                if concurrency_limit:
                    payload.concurrency_limit = concurrency_limit
                pool = await client.create_work_pool(payload)
                created = True
        return {
            "name": pool.name,
            "type": pool.type,
            "created": created,
            "concurrency_limit": pool.concurrency_limit,
        }

    async def _a_start_worker(
        self,
        pool: str,
        worker_type: str = "process",
        limit: int = 0,
        name: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            existing = self._workers.get(pool)
            if existing is not None and existing.task and not existing.task.done():
                return existing.to_dict()
        worker_cls = load_worker_class(worker_type)
        worker_name = name or f"{worker_type}-{self.config.name}-{pool}"[:60]
        handle = WorkerHandle(pool=pool, worker_type=worker_type, name=worker_name)
        kwargs: dict[str, Any] = {
            "work_pool_name": pool,
            "name": worker_name,
            "create_pool_if_not_found": True,
        }
        if limit:
            kwargs["limit"] = int(limit)
        worker = worker_cls(**kwargs)
        handle.worker = worker
        printer = lambda message: handle.logs.append(str(message))
        self._workers[pool] = handle

        async def _runner() -> None:
            self._emit("info", f"starting {worker_type} worker for pool '{pool}' (name={worker_name})")
            try:
                await worker.start(printer=printer)
            except asyncio.CancelledError:
                self._emit("warn", f"worker for pool '{pool}' cancelled")
                raise
            except Exception as exc:
                handle.logs.append(f"worker crashed: {exc!r}")
                self._emit("error", f"worker for pool '{pool}' crashed: {exc!r}")
            else:
                self._emit("info", f"worker for pool '{pool}' stopped")

        handle.task = asyncio.create_task(_runner(), name=f"worker-{pool}")
        await asyncio.sleep(0)
        self._emit("info", f"worker '{worker_name}' submitted for pool '{pool}'")
        return handle.to_dict()

    async def _a_stop_worker(self, pool: str) -> dict[str, Any]:
        handle = self._workers.get(pool)
        if handle is None:
            return {"pool": pool, "stopped": False, "reason": "worker not managed by this agent"}
        await self._stop_worker_async(handle)
        self._workers.pop(pool, None)
        return {"pool": pool, "stopped": True}

    async def _stop_worker_async(self, handle: WorkerHandle) -> None:
        task = handle.task
        if task is None or task.done():
            return
        task.cancel()
        with contextlib.suppress(BaseException):
            await task
        worker = handle.worker
        if worker is not None:
            with contextlib.suppress(Exception):
                await worker.teardown()

    async def _a_list_workers(self, pool: str | None = None) -> dict[str, Any]:
        from prefect.client.orchestration import get_client

        async with get_client() as client:
            pools = await client.read_work_pools()
            result: list[dict[str, Any]] = []
            for pool_obj in pools:
                if pool and pool_obj.name != pool:
                    continue
                workers = await client.read_workers_for_work_pool(pool_obj.name)
                result.append(
                    {
                        "pool": pool_obj.name,
                        "pool_type": pool_obj.type,
                        "status": getattr(pool_obj.status, "value", str(pool_obj.status)),
                        "workers": [
                            {
                                "name": w.name,
                                "status": getattr(w.status, "value", str(w.status)),
                                "last_heartbeat": _iso(w.last_heartbeat_time),
                            }
                            for w in workers
                        ],
                    }
                )
        return {
            "pools": result,
            "local": [h.to_dict() for h in self._workers.values()],
            "checked_at": iso_now(),
        }

    def _project_python(
        self,
        work_dir: Path,
        explicit_command: str,
        venv_python: Path | None,
    ) -> str:
        if venv_python is not None and Path(venv_python).is_file():
            return str(venv_python)
        if explicit_command:
            try:
                parts = shlex.split(explicit_command)
            except ValueError:
                parts = []
            if parts:
                candidate = Path(parts[0].strip("'\""))
                if candidate.is_file() and "python" in candidate.name.lower():
                    return str(candidate)
        return sys.executable

    def _extract_parameter_schema(
        self,
        entrypoint: str,
        work_dir: Path,
        explicit_command: str,
        venv_python: Path | None,
    ) -> dict[str, Any] | None:
        """在项目环境里导入 flow，读取参数 schema；失败时返回 None，保留原配置。"""
        python = self._project_python(work_dir, explicit_command, venv_python)
        env = os.environ.copy()
        env.setdefault("PREFECT_LOGGING_LEVEL", "ERROR")
        try:
            completed = subprocess.run(
                [python, "-c", FLOW_SCHEMA_SCRIPT, entrypoint],
                cwd=str(work_dir),
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=120,
                env=env,
            )
        except Exception as exc:  # noqa: BLE001
            self._emit("warn", f"无法读取 '{entrypoint}' 的参数定义：{exc!r}")
            return None

        stdout = completed.stdout or ""
        index = stdout.find(SCHEMA_MARKER)
        if completed.returncode != 0 or index < 0:
            output = ((completed.stderr or "") or stdout).strip().splitlines()
            detail = " | ".join(output[-4:]) if output else f"exit code {completed.returncode}"
            self._emit("warn", f"无法读取 '{entrypoint}' 的参数定义：{detail}")
            return None

        try:
            schema = json.loads(stdout[index + len(SCHEMA_MARKER):])
        except ValueError as exc:
            self._emit("warn", f"'{entrypoint}' 的参数定义不是有效 JSON：{exc!r}")
            return None
        if not isinstance(schema, dict):
            return None

        names = list((schema.get("properties") or {}).keys())
        self._emit(
            "info",
            f"flow '{entrypoint}' 参数：{', '.join(names) if names else '无'}",
        )
        return schema

    async def _a_deploy_flow(self, spec: dict[str, Any]) -> dict[str, Any]:
        from prefect.client.orchestration import get_client
        from prefect.client.schemas.actions import (
            DeploymentScheduleCreate,
            DeploymentUpdate,
        )
        from prefect.client.schemas.objects import Flow as FlowObject
        from prefect.client.schemas.schedules import construct_schedule

        flow_name = str(spec["flow_name"])
        deployment_name = str(spec["deployment_name"])
        full_name = f"{flow_name}/{deployment_name}"
        work_pool = str(spec.get("work_pool") or self.config.default_work_pool)
        entrypoint = str(spec["entrypoint"])
        work_dir = Path(str(spec["work_dir"]))
        paused = bool(spec.get("paused", False))
        tags = [t for t in (spec.get("tags") or []) if t]
        parameters = dict(spec.get("parameters") or {})
        schedules = [
            DeploymentScheduleCreate(schedule=construct_schedule(cron=str(item)))
            for item in (spec.get("schedules") or [])
            if str(item).strip()
        ]
        job_variables = {"working_dir": str(work_dir)}
        for key, value in (spec.get("job_variables") or {}).items():
            job_variables[key] = value

        explicit_command = str(spec.get("command") or "").strip()
        venv_python = venv_python_path(work_dir)
        if explicit_command:
            job_variables["command"] = explicit_command
        elif spec.get("use_venv", True) and venv_python is not None:
            job_variables["command"] = shlex.join(
                [str(venv_python), "-m", "prefect.engine"]
            )
            self._emit(
                "info",
                f"flow runs of '{flow_name}/{deployment_name}' use venv interpreter {venv_python}",
            )

        pull_steps = [
            {
                "prefect.deployments.steps.set_working_directory": {
                    "directory": str(work_dir)
                }
            }
        ]

        parameter_schema = await asyncio.to_thread(
            self._extract_parameter_schema,
            entrypoint,
            work_dir,
            explicit_command,
            venv_python,
        )

        async with get_client() as client:
            try:
                await client.read_work_pool(work_pool)
            except Exception as exc:
                if not is_not_found(exc):
                    raise
                from prefect.client.schemas.actions import WorkPoolCreate

                await client.create_work_pool(WorkPoolCreate(name=work_pool, type="process"))

            try:
                flow = await client.read_flow_by_name(flow_name)
                flow_id = flow.id
                flow_created = False
            except Exception as exc:
                if not is_not_found(exc):
                    raise
                flow_id = await client.create_flow(FlowObject(name=flow_name))
                flow_created = True

            created = False
            try:
                existing = await client.read_deployment_by_name(full_name)
                deployment_id = existing.id
                update_kwargs: dict[str, Any] = {
                    "work_pool_name": work_pool,
                    "entrypoint": entrypoint,
                    "path": "",
                    "parameters": parameters,
                    "tags": tags,
                    "paused": paused,
                    "schedules": schedules,
                    "job_variables": job_variables,
                    "pull_steps": pull_steps,
                    "description": str(spec.get("description") or ""),
                }
                if parameter_schema is not None:
                    update_kwargs["parameter_openapi_schema"] = parameter_schema
                await client.update_deployment(deployment_id, DeploymentUpdate(**update_kwargs))
            except Exception as exc:
                if not is_not_found(exc):
                    raise
                created = True
                create_kwargs: dict[str, Any] = {
                    "flow_id": flow_id,
                    "name": deployment_name,
                    "work_pool_name": work_pool,
                    "entrypoint": entrypoint,
                    "path": "",
                    "parameters": parameters,
                    "tags": tags,
                    "paused": paused,
                    "schedules": schedules,
                    "job_variables": job_variables,
                    "pull_steps": pull_steps,
                    "description": str(spec.get("description") or ""),
                }
                if parameter_schema is not None:
                    create_kwargs["parameter_openapi_schema"] = parameter_schema
                deployment_id = await client.create_deployment(**create_kwargs)
            deployment = await client.read_deployment(deployment_id)

        self._emit(
            "info",
            f"{'created' if created else 'updated'} deployment '{full_name}' -> pool '{work_pool}', entrypoint '{entrypoint}'",
        )
        return {
            "deployment_id": str(deployment.id),
            "name": deployment.name,
            "full_name": full_name,
            "flow_created": flow_created,
            "work_pool_name": deployment.work_pool_name,
            "entrypoint": deployment.entrypoint,
            "path": deployment.path,
            "paused": deployment.paused,
            "tags": list(deployment.tags or []),
            "schedules": [
                getattr(s.schedule, "cron", None) or str(type(s.schedule).__name__)
                for s in (deployment.schedules or [])
            ],
            "job_variables": deployment.job_variables,
            "pull_steps": deployment.pull_steps,
            "working_dir": str(work_dir),
            "venv_python": str(venv_python) if venv_python else None,
            "parameter_schema": parameter_schema,
            "created": created,
        }

    async def _a_undeploy_flow(self, full_name: str) -> dict[str, Any]:
        from prefect.client.orchestration import get_client

        async with get_client() as client:
            try:
                deployment = await client.read_deployment_by_name(full_name)
            except Exception as exc:
                if not is_not_found(exc):
                    raise
                return {"name": full_name, "deleted": False, "reason": "not found"}
            await client.delete_deployment(deployment.id)
        return {"name": full_name, "deleted": True}

    async def _a_set_deployment_paused(self, full_name: str, paused: bool) -> dict[str, Any]:
        deployment_id = await self._deployment_id_or_raise(full_name)
        from prefect.client.orchestration import get_client

        async with get_client() as client:
            await client.set_deployment_paused_state(deployment_id, paused=paused)
            updated = await client.read_deployment(deployment_id)
        return {"name": full_name, "paused": updated.paused}

    async def _deployment_id_or_raise(self, full_name: str) -> Any:
        from prefect.client.orchestration import get_client

        async with get_client() as client:
            try:
                deployment = await client.read_deployment_by_name(full_name)
            except Exception as exc:
                if not is_not_found(exc):
                    raise
                raise RuntimeError(f"deployment {full_name!r} not found") from exc
            return deployment.id

    async def _a_trigger_deployment(
        self, full_name: str, parameters: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        from prefect.client.orchestration import get_client

        deployment_id = await self._deployment_id_or_raise(full_name)
        async with get_client() as client:
            deployment = await client.read_deployment(deployment_id)
            if deployment.paused:
                await client.set_deployment_paused_state(deployment_id, paused=False)
            flow_run = await client.create_flow_run_from_deployment(
                deployment_id,
                parameters=parameters or {},
            )
        return {
            "flow_run_id": str(flow_run.id),
            "name": flow_run.name,
            "state": getattr(flow_run.state, "name", None) if flow_run.state else None,
            "deployment": full_name,
        }

    async def _a_list_deployments(self, work_pool: str | None = None) -> dict[str, Any]:
        from prefect.client.orchestration import get_client

        async with get_client() as client:
            flows = await fetch_all(client, "read_flows")
            names = {str(f.id): f.name for f in flows}
            deployments = await fetch_all(client, "read_deployments")
            items = []
            for dep in deployments:
                if work_pool and dep.work_pool_name != work_pool:
                    continue
                items.append(
                    {
                        "id": str(dep.id),
                        "name": dep.name,
                        "full_name": f"{names.get(str(dep.flow_id), 'unknown')}/{dep.name}",
                        "flow_id": str(dep.flow_id),
                        "work_pool_name": dep.work_pool_name,
                        "entrypoint": dep.entrypoint,
                        "path": dep.path,
                        "paused": dep.paused,
                        "tags": list(dep.tags or []),
                        "schedules": [
                            getattr(s.schedule, "cron", None) or str(type(s.schedule).__name__)
                            for s in (dep.schedules or [])
                        ],
                        "parameters": dep.parameters,
                        "updated": _iso(dep.updated),
                    }
                )
        return {"deployments": items, "checked_at": iso_now()}

    async def _a_list_flow_runs(self, limit: int = 20, deployment: str | None = None) -> dict[str, Any]:
        from prefect.client.orchestration import get_client
        from prefect.client.schemas.filters import FlowRunFilter, FlowRunFilterDeploymentId

        filters = None
        if deployment:
            filters = FlowRunFilter(
                deployment_id=FlowRunFilterDeploymentId(id=await self._deployment_id_or_raise(deployment))
            )
        async with get_client() as client:
            runs = await client.read_flow_runs(flow_run_filter=filters, limit=limit)
            flows = await fetch_all(client, "read_flows")
            names = {str(f.id): f.name for f in flows}
            deployments = await fetch_all(client, "read_deployments")
            dep_names = {str(d.id): d.name for d in deployments}
            items = []
            for run in runs:
                items.append(
                    {
                        "id": str(run.id),
                        "name": run.name,
                        "flow_name": names.get(str(run.flow_id), "unknown"),
                        "deployment_id": str(run.deployment_id) if run.deployment_id else None,
                        "deployment_name": dep_names.get(str(run.deployment_id)),
                        "state_type": run.state_type.value if run.state_type else None,
                        "state_name": run.state_name,
                        "expected_start_time": _iso(run.expected_start_time),
                        "start_time": _iso(run.start_time),
                        "end_time": _iso(run.end_time),
                        "total_run_time_seconds": _seconds(run.total_run_time),
                        "work_pool_name": run.work_pool_name,
                    }
                )
        return {"runs": items, "checked_at": iso_now()}

    def drain_worker_logs(self, pool: str | None = None) -> list[str]:
        lines: list[str] = []
        for key, handle in self._workers.items():
            if pool and key != pool:
                continue
            for line in handle.logs:
                lines.append(f"[{key}] {line}")
            handle.logs.clear()
        return lines