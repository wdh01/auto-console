from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..config import ServerConfig
from ..fsutil import iso_now
from ..protocol import Message, TaskStatus


@dataclass
class TaskRecord:
    id: str
    agent_id: str
    agent_name: str
    kind: str
    params: dict[str, Any]
    title: str
    step_index: int = 0
    step_count: int = 1
    next_task_id: str | None = None
    status: str = TaskStatus.PENDING.value
    created_at: str = field(default_factory=iso_now)
    started_at: str | None = None
    finished_at: str | None = None
    result: Any = None
    error: dict[str, Any] | None = None
    logs: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=4000))

    def add_log(self, text: str, stream: str = "info") -> None:
        self.logs.append({"ts": iso_now(), "stream": stream, "text": text})

    def to_dict(self, with_log: bool = False) -> dict[str, Any]:
        data: dict[str, Any] = {
            "id": self.id,
            "agent_id": self.agent_id,
            "agent_name": self.agent_name,
            "kind": self.kind,
            "params": self.params,
            "title": self.title,
            "step_index": self.step_index,
            "step_count": self.step_count,
            "next_task_id": self.next_task_id,
            "status": self.status,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "result": self.result,
            "error": self.error,
            "log_count": len(self.logs),
        }
        if with_log:
            data["logs"] = list(self.logs)
        return data


class AgentSession:
    def __init__(self, agent_id: str, websocket: Any, name: str) -> None:
        self.id = agent_id
        self.name = name
        self.websocket = websocket
        self.connected_at = iso_now()
        self.last_seen = iso_now()
        self.remote: str = ""
        self.info: dict[str, Any] = {}
        self.state: dict[str, Any] = {}
        self.pending: dict[str, TaskRecord] = {}
        self.current_task_id: str | None = None
        self.screen_stream_id: str | None = None
        self.closed = False
        self.connection: Any = None

    async def send(self, message: dict[str, Any]) -> bool:
        if self.closed or self.websocket is None:
            return False
        try:
            await self.websocket.send_json(message)
            return True
        except Exception:
            self.closed = True
            return False

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "online": not self.closed,
            "connected_at": self.connected_at,
            "last_seen": self.last_seen,
            "remote": self.remote,
            "info": self.info,
            "state": self.state,
            "running_task": self.current_task_id,
            "screen_streaming": bool(self.screen_stream_id),
        }


class Hub:
    def __init__(self) -> None:
        self._clients: set[Any] = set()
        self._lock = asyncio.Lock()

    async def add(self, websocket: Any) -> None:
        async with self._lock:
            self._clients.add(websocket)

    async def remove(self, websocket: Any) -> None:
        async with self._lock:
            self._clients.discard(websocket)

    async def publish(self, message: dict[str, Any]) -> None:
        async with self._lock:
            clients = list(self._clients)
        dead: list[Any] = []
        for client in clients:
            try:
                await client.send_json(message)
            except Exception:
                dead.append(client)
        if dead:
            async with self._lock:
                for client in dead:
                    self._clients.discard(client)


class Registry:
    def __init__(self, config: ServerConfig) -> None:
        self.config = config
        self.hub = Hub()
        self.agents: dict[str, AgentSession] = {}
        self.tasks: dict[str, TaskRecord] = {}
        self.artifacts: dict[str, dict[str, Any]] = {}
        self.screens: dict[str, set[Any]] = {}
        self.requests: dict[str, tuple[str, asyncio.Future[dict[str, Any]]]] = {}
        self._screen_params: dict[str, dict[str, Any]] = {}
        self._screen_lock = asyncio.Lock()
        self._task_order: deque[str] = deque()
        self._lock = asyncio.Lock()
        self._load_artifacts()

    def _load_artifacts(self) -> None:
        meta_dir = self.config.artifacts_dir
        if not meta_dir.exists():
            return
        for meta_file in meta_dir.glob("*.json"):
            import json

            try:
                data = json.loads(meta_file.read_text(encoding="utf-8"))
            except Exception:
                continue
            if not (meta_dir / f"{data.get('id')}.zip").exists():
                continue
            self.artifacts[data["id"]] = data

    def artifact_path(self, artifact_id: str) -> Path:
        return self.config.artifacts_dir / f"{artifact_id}.zip"

    def save_artifact(self, meta: dict[str, Any]) -> None:
        import json

        self.artifacts[meta["id"]] = meta
        (self.config.artifacts_dir / f"{meta['id']}.json").write_text(
            json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
        )

    def remove_artifact(self, artifact_id: str) -> bool:
        meta = self.artifacts.pop(artifact_id, None)
        if meta is None:
            return False
        for suffix in (".zip", ".json"):
            with contextlib.suppress(OSError):
                (self.config.artifacts_dir / f"{artifact_id}{suffix}").unlink()
        return True

    def add_task(self, task: TaskRecord) -> None:
        self.tasks[task.id] = task
        self._task_order.append(task.id)
        while len(self._task_order) > self.config.task_history:
            old = self._task_order.popleft()
            self.tasks.pop(old, None)

    def task_list(self, agent_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        items = [t.to_dict() for t in self.tasks.values()]
        if agent_id:
            items = [t for t in items if t["agent_id"] == agent_id]
        items.sort(key=lambda t: t["created_at"], reverse=True)
        return items[:limit]

    def agents_list(self) -> list[dict[str, Any]]:
        items = [a.to_dict() for a in self.agents.values()]
        items.sort(key=lambda a: (not a["online"], a["name"]))
        return items

    def artifacts_list(self) -> list[dict[str, Any]]:
        items = list(self.artifacts.values())
        items.sort(key=lambda a: a.get("created_at", ""), reverse=True)
        return items

    async def notify_agents(self) -> None:
        await self.hub.publish({"type": "agents", "agents": self.agents_list()})

    async def notify_task(self, task: TaskRecord, log: dict[str, Any] | None = None) -> None:
        payload: dict[str, Any] = {"type": "task", "task": task.to_dict()}
        if log is not None:
            payload["log"] = log
        await self.hub.publish(payload)

    async def notify_artifacts(self) -> None:
        await self.hub.publish({"type": "artifacts", "artifacts": self.artifacts_list()})

    def find_agent(self, agent_id: str) -> AgentSession | None:
        return self.agents.get(agent_id)

    def find_agent_by_name(self, name: str) -> AgentSession | None:
        for agent in self.agents.values():
            if agent.name == name:
                return agent
        return None

    async def call_agent(
        self,
        agent_id: str,
        kind: str,
        params: dict[str, Any],
        timeout: float = 30.0,
    ) -> dict[str, Any]:
        """Send a one-off task and wait for its result.

        Log browsing uses this instead of saving a TaskRecord so paging through
        a log does not flood the task history.
        """
        session = self.find_agent(agent_id)
        if session is None or session.closed or session.connection is None:
            raise LookupError("agent is offline")
        request_id = uuid.uuid4().hex
        future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self.requests[request_id] = (agent_id, future)
        try:
            sent = await session.send(
                {
                    "type": Message.TASK.value,
                    "task_id": request_id,
                    "kind": kind,
                    "params": params,
                }
            )
            if not sent:
                raise LookupError("agent is offline")
            return await asyncio.wait_for(future, timeout)
        finally:
            self.requests.pop(request_id, None)

    def resolve_request(self, task_id: str, result: dict[str, Any]) -> bool:
        entry = self.requests.pop(task_id, None)
        if entry is None:
            return False
        _agent_id, future = entry
        if not future.done():
            future.set_result(result)
        return True

    async def screen_watch(
        self, websocket: Any, agent_id: str, params: dict[str, Any]
    ) -> dict[str, Any]:
        """Subscribe one GUI socket to an agent screen.

        Several consoles can watch the same machine: the first subscriber picks
        the capture parameters, later ones share that stream.
        """
        session = self.find_agent(agent_id)
        if session is None or session.closed:
            raise LookupError("agent is offline")
        async with self._screen_lock:
            watchers = self.screens.setdefault(agent_id, set())
            fresh = not watchers
            watchers.add(websocket)
            stream_id = session.screen_stream_id
            start = fresh or not stream_id
            if start:
                stream_id = uuid.uuid4().hex[:12]
                session.screen_stream_id = stream_id
                self._screen_params[agent_id] = dict(params)
        if start:
            await session.send(
                {
                    "type": Message.SCREEN_START.value,
                    "stream_id": stream_id,
                    "params": params,
                }
            )
            await self.notify_agents()
        return {"stream_id": stream_id, "shared": not start}

    async def screen_unwatch(self, websocket: Any, agent_id: str) -> None:
        async with self._screen_lock:
            watchers = self.screens.get(agent_id)
            if not watchers:
                return
            watchers.discard(websocket)
            if watchers:
                return
            self.screens.pop(agent_id, None)
            self._screen_params.pop(agent_id, None)
            session = self.find_agent(agent_id)
            stream_id = session.screen_stream_id if session is not None else None
            if session is not None:
                session.screen_stream_id = None
        if session is not None:
            await session.send(
                {"type": Message.SCREEN_STOP.value, "stream_id": stream_id}
            )
            await self.notify_agents()

    async def screen_unwatch_all(self, websocket: Any) -> None:
        for agent_id in list(self.screens):
            await self.screen_unwatch(websocket, agent_id)

    async def screen_publish(self, agent_id: str, frame: bytes) -> None:
        watchers = list(self.screens.get(agent_id) or ())
        dead: list[Any] = []
        for websocket in watchers:
            try:
                await asyncio.wait_for(websocket.send_bytes(frame), timeout=5)
            except Exception:
                dead.append(websocket)
        for websocket in dead:
            await self.screen_unwatch(websocket, agent_id)

    async def screen_notify(self, agent_id: str, message: dict[str, Any]) -> None:
        watchers = list(self.screens.get(agent_id) or ())
        payload = {**message, "agent_id": agent_id}
        dead: list[Any] = []
        for websocket in watchers:
            try:
                await websocket.send_json(payload)
            except Exception:
                dead.append(websocket)
        for websocket in dead:
            await self.screen_unwatch(websocket, agent_id)

    async def register(self, session: AgentSession) -> None:
        async with self._lock:
            old = self.agents.get(session.id)
            if old is not None and old is not session and old.websocket is not None:
                old.closed = True
                with contextlib.suppress(Exception):
                    await old.websocket.close(code=1012)
            self.agents[session.id] = session
        await self.notify_agents()
        params = self._screen_params.get(session.id)
        if params and self.screens.get(session.id):
            stream_id = uuid.uuid4().hex[:12]
            session.screen_stream_id = stream_id
            await session.send(
                {
                    "type": Message.SCREEN_START.value,
                    "stream_id": stream_id,
                    "params": params,
                }
            )
            await self.notify_agents()

    async def unregister(self, session: AgentSession) -> None:
        async with self._lock:
            current = self.agents.get(session.id) is session
            if current:
                del self.agents[session.id]
        if current:
            session.screen_stream_id = None
            watchers = list(self.screens.get(session.id) or ())
            for websocket in watchers:
                with contextlib.suppress(Exception):
                    await websocket.send_json(
                        {
                            "type": Message.SCREEN_STATE.value,
                            "agent_id": session.id,
                            "state": "offline",
                        }
                    )
        for task_id in list(session.pending):
            task = self.tasks.get(task_id)
            if task is not None and task.status in (
                TaskStatus.PENDING.value,
                TaskStatus.RUNNING.value,
            ):
                task.status = TaskStatus.FAILED.value
                task.error = {"kind": "disconnected", "message": "agent disconnected"}
                task.finished_at = iso_now()
                await self.notify_task(task)
        for request_id, (owner, future) in list(self.requests.items()):
            if owner != session.id:
                continue
            self.requests.pop(request_id, None)
            if not future.done():
                future.set_exception(ConnectionError("agent disconnected"))
        await self.notify_agents()
