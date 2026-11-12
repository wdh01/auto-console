from __future__ import annotations

import asyncio
import contextlib
import secrets
import shutil
import uuid
from pathlib import Path
from typing import Any

from fastapi import (
    Body,
    Depends,
    FastAPI,
    File,
    Form,
    Header,
    HTTPException,
    Query,
    Request,
    UploadFile,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from ..config import DEFAULT_EXCLUDES, ServerConfig
from ..fsutil import build_zip, iso_now, safe_join
from ..protocol import Message, PROTOCOL_VERSION, TASK_KINDS, TaskStatus
from .connection import AgentConnection
from .state import AgentSession, Registry, TaskRecord

WEB_DIR = Path(__file__).parent / "web"


class AuthError(Exception):
    pass


def create_app(config: ServerConfig) -> FastAPI:
    config = config.resolve()
    config.ensure_dirs()
    config.load_or_create_token()
    registry = Registry(config)

    app = FastAPI(title="AutoConsole", version="0.1.0", docs_url="/api/docs")
    app.state.config = config
    app.state.registry = registry
    if config.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=config.cors_origins,
            allow_credentials=True,
            allow_methods=["*"],
            allow_headers=["*"],
        )

    def check_token(token: str | None) -> None:
        if not token or not secrets.compare_digest(token, config.token):
            raise AuthError("invalid token")

    def auth_dependency(
        authorization: str | None = Header(default=None),
        token: str | None = Query(default=None),
    ) -> None:
        value = token
        if not value and authorization and authorization.lower().startswith("bearer "):
            value = authorization[7:].strip()
        try:
            check_token(value)
        except AuthError as exc:
            raise HTTPException(status_code=401, detail=str(exc)) from exc

    @app.exception_handler(AuthError)
    async def auth_error_handler(_: Request, exc: AuthError) -> JSONResponse:
        return JSONResponse(status_code=401, content={"detail": str(exc)})

    @app.get("/api/health")
    async def health() -> dict[str, Any]:
        return {
            "ok": True,
            "protocol": PROTOCOL_VERSION,
            "agents": len(registry.agents),
            "online_agents": len([a for a in registry.agents.values() if not a.closed]),
        }

    @app.get("/api/me")
    async def me() -> dict[str, Any]:
        return {"ok": True, "server_time": iso_now()}

    @app.get("/api/state", dependencies=[Depends(auth_dependency)])
    async def get_state() -> dict[str, Any]:
        return {
            "agents": registry.agents_list(),
            "artifacts": registry.artifacts_list(),
            "tasks": registry.task_list(limit=80),
            "server_time": iso_now(),
        }

    @app.get("/api/agents", dependencies=[Depends(auth_dependency)])
    async def list_agents() -> dict[str, Any]:
        return {"agents": registry.agents_list()}

    @app.post("/api/agents/{agent_id}/rename", dependencies=[Depends(auth_dependency)])
    async def rename_agent(agent_id: str, payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        session = registry.find_agent(agent_id)
        if session is None:
            raise HTTPException(status_code=404, detail="agent not found")
        name = str(payload.get("name", "")).strip()
        if not name:
            raise HTTPException(status_code=400, detail="name is required")
        session.name = name
        await registry.notify_agents()
        return {"ok": True, "agent": session.to_dict()}

    @app.post("/api/agents/{agent_id}/disconnect", dependencies=[Depends(auth_dependency)])
    async def disconnect_agent(agent_id: str) -> dict[str, Any]:
        session = registry.find_agent(agent_id)
        if session is None:
            raise HTTPException(status_code=404, detail="agent not found")
        await session.send({"type": "bye", "reason": "disconnected by operator"})
        session.closed = True
        with contextlib.suppress(Exception):
            await session.websocket.close(code=1000)
        await registry.unregister(session)
        return {"ok": True}

    @app.get("/api/artifacts", dependencies=[Depends(auth_dependency)])
    async def list_artifacts() -> dict[str, Any]:
        return {"artifacts": registry.artifacts_list()}

    @app.post("/api/artifacts/upload", dependencies=[Depends(auth_dependency)])
    async def upload_artifact(
        files: list[UploadFile] = File(...),
        name: str = Form(default=""),
        note: str = Form(default=""),
    ) -> dict[str, Any]:
        if not files:
            raise HTTPException(status_code=400, detail="no files provided")
        staging = config.data_dir / "staging" / uuid.uuid4().hex[:12]
        staging.mkdir(parents=True, exist_ok=True)
        total = 0
        items: list[tuple[str, Path]] = []
        try:
            for upload in files:
                raw_name = (upload.filename or "").replace("\\", "/")
                rel = "/".join(p for p in raw_name.split("/") if p not in ("", ".", ".."))
                if not rel:
                    continue
                if any(p == ".." for p in raw_name.split("/")):
                    raise HTTPException(status_code=400, detail=f"illegal filename: {raw_name}")
                target = safe_join(staging, rel)
                target.parent.mkdir(parents=True, exist_ok=True)
                with open(target, "wb") as out:
                    while True:
                        chunk = await upload.read(1024 * 1024)
                        if not chunk:
                            break
                        total += len(chunk)
                        if total > config.max_upload_bytes:
                            raise HTTPException(status_code=413, detail="upload too large")
                        out.write(chunk)
                items.append((rel, target))
            if not items:
                raise HTTPException(status_code=400, detail="no valid files provided")
            display = name.strip() or Path(items[0][0]).name
            existing = next(
                (a for a in registry.artifacts.values() if a.get("name") == display),
                None,
            )
            artifact_id = existing["id"] if existing else uuid.uuid4().hex[:12]
            zip_path = registry.artifact_path(artifact_id)
            entries = build_zip(zip_path, items, DEFAULT_EXCLUDES)
            meta = {
                "id": artifact_id,
                "name": display,
                "note": note,
                "created_at": iso_now(),
                "file_count": len(entries),
                "total_size": sum(e["size"] for e in entries),
                "entries": entries,
            }
            registry.save_artifact(meta)
        finally:
            shutil.rmtree(staging, ignore_errors=True)
        await registry.notify_artifacts()
        return {"artifact": meta, "replaced": existing is not None}

    @app.post("/api/artifacts/snapshot", dependencies=[Depends(auth_dependency)])
    async def snapshot_dir(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        source = Path(str(payload.get("path", ""))).expanduser()
        if not source.is_dir():
            raise HTTPException(status_code=400, detail=f"not a directory: {source}")
        artifact_id = uuid.uuid4().hex[:12]
        zip_path = registry.artifact_path(artifact_id)
        from ..fsutil import zip_from_dir

        entries = zip_from_dir(source, zip_path, DEFAULT_EXCLUDES)
        meta = {
            "id": artifact_id,
            "name": str(payload.get("name") or source.name),
            "note": str(payload.get("note", "")),
            "created_at": iso_now(),
            "file_count": len(entries),
            "total_size": sum(e["size"] for e in entries),
            "entries": entries,
        }
        registry.save_artifact(meta)
        await registry.notify_artifacts()
        return {"artifact": meta}

    @app.delete("/api/artifacts/{artifact_id}", dependencies=[Depends(auth_dependency)])
    async def delete_artifact(artifact_id: str) -> dict[str, Any]:
        if not registry.remove_artifact(artifact_id):
            raise HTTPException(status_code=404, detail="artifact not found")
        await registry.notify_artifacts()
        return {"ok": True}

    @app.get("/api/artifacts/{artifact_id}/download", dependencies=[Depends(auth_dependency)])
    async def download_artifact(artifact_id: str) -> FileResponse:
        meta = registry.artifacts.get(artifact_id)
        path = registry.artifact_path(artifact_id)
        if meta is None or not path.exists():
            raise HTTPException(status_code=404, detail="artifact not found")
        return FileResponse(
            path,
            media_type="application/zip",
            filename=f"{meta['name'] or artifact_id}.zip",
        )

    @app.post("/api/tasks", dependencies=[Depends(auth_dependency)])
    async def create_tasks(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        agent_ids: list[str] = list(payload.get("agent_ids") or [])
        steps: list[dict[str, Any]] = list(payload.get("steps") or [])
        if not agent_ids:
            raise HTTPException(status_code=400, detail="agent_ids is required")
        if not steps:
            raise HTTPException(status_code=400, detail="steps is required")
        for step in steps:
            if step.get("kind") not in TASK_KINDS:
                raise HTTPException(
                    status_code=400, detail=f"unknown task kind: {step.get('kind')}"
                )
        created: list[dict[str, Any]] = []
        for agent_id in agent_ids:
            session = registry.find_agent(agent_id)
            if session is None or session.closed:
                continue
            if session.connection is None:
                continue
            step_count = len(steps)
            records: list[TaskRecord] = []
            for index, step in enumerate(steps):
                task = TaskRecord(
                    id=uuid.uuid4().hex,
                    agent_id=session.id,
                    agent_name=session.name,
                    kind=str(step["kind"]),
                    params=dict(step.get("params") or {}),
                    title=str(step.get("title") or step["kind"]),
                    step_index=index,
                    step_count=step_count,
                )
                registry.add_task(task)
                records.append(task)
            session.connection.dispatch_chain(records)
            created.extend(task.to_dict() for task in records)
        if not created:
            raise HTTPException(status_code=409, detail="no online agent selected")
        return {"tasks": created}

    @app.get("/api/tasks", dependencies=[Depends(auth_dependency)])
    async def list_tasks(
        agent_id: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> dict[str, Any]:
        return {"tasks": registry.task_list(agent_id=agent_id, limit=limit)}

    @app.get("/api/tasks/{task_id}", dependencies=[Depends(auth_dependency)])
    async def get_task(task_id: str) -> dict[str, Any]:
        task = registry.tasks.get(task_id)
        if task is None:
            raise HTTPException(status_code=404, detail="task not found")
        return {"task": task.to_dict(with_log=True)}

    @app.post("/api/tasks/{task_id}/cancel", dependencies=[Depends(auth_dependency)])
    async def cancel_task(task_id: str) -> dict[str, Any]:
        task = registry.tasks.get(task_id)
        if task is None:
            raise HTTPException(status_code=404, detail="task not found")
        session = registry.find_agent(task.agent_id)
        if session is None or task_id not in session.pending:
            raise HTTPException(status_code=409, detail="task is not pending on the agent")
        if task.status == TaskStatus.PENDING.value and session.connection is not None:
            await session.connection.cancel_waiting(task)
            return {"ok": True}
        await session.send({"type": Message.TASK_CANCEL.value, "task_id": task_id})
        return {"ok": True}

    async def call_agent_task(
        agent_id: str,
        kind: str,
        params: dict[str, Any],
        timeout: float = 30.0,
    ) -> Any:
        if not agent_id:
            raise HTTPException(status_code=400, detail="agent_id is required")
        try:
            result = await registry.call_agent(agent_id, kind, params, timeout)
        except LookupError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except asyncio.TimeoutError as exc:
            raise HTTPException(status_code=504, detail="agent response timeout") from exc
        except ConnectionError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if not isinstance(result, dict) or not result.get("ok"):
            error = (result or {}).get("error") or {}
            message = error.get("message") if isinstance(error, dict) else str(error)
            raise HTTPException(status_code=400, detail=str(message or "agent request failed"))
        return result.get("data")

    @app.post("/api/logs/list", dependencies=[Depends(auth_dependency)])
    async def list_logs(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        data = await call_agent_task(
            str(payload.get("agent_id") or ""),
            "list_logs",
            {"path": str(payload.get("path") or "")},
        )
        return {"ok": True, "result": data}

    @app.post("/api/logs/read", dependencies=[Depends(auth_dependency)])
    async def read_log(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        try:
            offset = max(0, int(payload.get("offset") or 0))
            limit = max(1, min(int(payload.get("limit") or 500), 5000))
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail="invalid pagination") from exc
        data = await call_agent_task(
            str(payload.get("agent_id") or ""),
            "read_log",
            {
                "path": str(payload.get("path") or ""),
                "offset": offset,
                "limit": limit,
                "tail": bool(payload.get("tail")),
            },
        )
        return {"ok": True, "result": data}

    @app.websocket("/ws/agent")
    async def agent_socket(websocket: WebSocket) -> None:
        token = websocket.query_params.get("token")
        try:
            check_token(token)
        except AuthError:
            await websocket.close(code=4401)
            return
        await websocket.accept()
        hello: dict[str, Any] = {}
        try:
            hello = await asyncio.wait_for(websocket.receive_json(), timeout=15)
        except Exception:
            hello = {}
        agent_id = str(hello.get("agent_id") or "").strip()
        name = str(hello.get("name") or agent_id or "agent")
        if not agent_id:
            agent_id = f"agent-{uuid.uuid4().hex[:8]}"
        session = AgentSession(agent_id=agent_id, websocket=websocket, name=name)
        session.info = hello.get("info") or {}
        connection = AgentConnection(session=session, registry=registry)
        session.connection = connection
        await registry.register(session)
        await websocket.send_json(
            {
                "type": Message.WELCOME.value,
                "protocol": PROTOCOL_VERSION,
                "agent_id": agent_id,
                "server_time": iso_now(),
            }
        )
        await connection.run()

    @app.websocket("/ws/gui")
    async def gui_socket(websocket: WebSocket) -> None:
        token = websocket.query_params.get("token")
        try:
            check_token(token)
        except AuthError:
            await websocket.close(code=4401)
            return
        await websocket.accept()
        await registry.hub.add(websocket)
        try:
            await websocket.send_json(
                {
                    "type": "state",
                    "agents": registry.agents_list(),
                    "artifacts": registry.artifacts_list(),
                    "tasks": registry.task_list(limit=80),
                    "server_time": iso_now(),
                }
            )
            while True:
                message = await websocket.receive_json()
                kind = message.get("type")
                if kind == "ping":
                    await websocket.send_json({"type": "pong", "server_time": iso_now()})
                elif kind == Message.SCREEN_WATCH.value:
                    await _watch_screen(websocket, message)
                elif kind == Message.SCREEN_UNWATCH.value:
                    agent_id = str(message.get("agent_id") or "")
                    if agent_id:
                        await registry.screen_unwatch(websocket, agent_id)
        except WebSocketDisconnect:
            pass
        except Exception:
            pass
        finally:
            await registry.screen_unwatch_all(websocket)
            await registry.hub.remove(websocket)

    async def _watch_screen(websocket: WebSocket, message: dict[str, Any]) -> None:
        agent_id = str(message.get("agent_id") or "")
        if not agent_id:
            await websocket.send_json(
                {"type": Message.SCREEN_STATE.value, "state": "error", "message": "agent_id is required"}
            )
            return
        try:
            params = {
                "source": str(message.get("source") or "desktop"),
                "monitor": max(0, int(message.get("monitor") or 0)),
                "fps": float(message.get("fps") or 2),
                "max_width": int(message.get("max_width") or 1280),
                "quality": int(message.get("quality") or 55),
            }
        except (TypeError, ValueError):
            await websocket.send_json(
                {
                    "type": Message.SCREEN_STATE.value,
                    "agent_id": agent_id,
                    "state": "error",
                    "message": "invalid screen parameters",
                }
            )
            return
        try:
            result = await registry.screen_watch(websocket, agent_id, params)
        except LookupError as exc:
            await websocket.send_json(
                {
                    "type": Message.SCREEN_STATE.value,
                    "agent_id": agent_id,
                    "state": "error",
                    "message": str(exc),
                }
            )
            return
        await websocket.send_json(
            {
                "type": Message.SCREEN_WATCH_OK.value,
                "agent_id": agent_id,
                "params": params,
                **result,
            }
        )

    app.mount("/static", StaticFiles(directory=str(WEB_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(WEB_DIR / "index.html")

    return app
