from __future__ import annotations

import asyncio
import json
from typing import Any

from ..fsutil import iso_now
from ..protocol import Message, TaskStatus, pack_gui_frame
from .state import AgentSession, Registry, TaskRecord


class AgentConnection:
    def __init__(self, session: AgentSession, registry: Registry) -> None:
        self.session = session
        self.registry = registry
        self._running: set[str] = set()

    async def run(self) -> None:
        websocket = self.session.websocket
        agent_id = self.session.id
        try:
            if websocket.client is not None:
                self.session.remote = getattr(websocket.client, "host", "") or ""
            while True:
                event = await websocket.receive()
                if event.get("type") == "websocket.disconnect":
                    break
                self.session.last_seen = iso_now()
                text = event.get("text")
                if text is not None:
                    try:
                        message = json.loads(text)
                    except ValueError:
                        continue
                    if isinstance(message, dict):
                        await self._route(message)
                    continue
                frame = event.get("bytes")
                if frame:
                    await self._on_screen_frame(frame)
        except Exception:
            pass
        finally:
            self.session.closed = True
            if self.registry.agents.get(agent_id) is self.session:
                await self.registry.unregister(self.session)

    async def _on_screen_frame(self, data: bytes) -> None:
        if not self.registry.screens.get(self.session.id):
            return
        await self.registry.screen_publish(
            self.session.id, pack_gui_frame(self.session.id, data)
        )

    async def _route(self, message: dict[str, Any]) -> None:
        kind = message.get("type")
        if kind == Message.HEARTBEAT.value:
            if message.get("state") is not None:
                self.session.state = message["state"]
            if message.get("info") is not None:
                self.session.info = message["info"]
            await self.session.send({"type": "welcome", "server_time": iso_now()})
        elif kind == Message.TASK_RESULT.value:
            await self._on_task_result(message)
        elif kind == Message.TASK_LOG.value:
            self._on_task_log(message)
        elif kind == Message.TASK_PROGRESS.value:
            self._on_task_progress(message)
        elif kind in (Message.SCREEN_INFO.value, Message.SCREEN_STATE.value):
            if kind == Message.SCREEN_STATE.value and message.get("state") in (
                "error",
                "stopped",
            ):
                self.session.screen_stream_id = None
                await self.registry.notify_agents()
            await self.registry.screen_notify(self.session.id, message)
        elif kind == Message.STATUS.value:
            self.session.state = message.get("state") or {}
            if message.get("info") is not None:
                self.session.info = message["info"]
            await self.registry.notify_agents()

    async def _on_task_result(self, message: dict[str, Any]) -> None:
        task_id = str(message.get("task_id", ""))
        self.session.pending.pop(task_id, None)
        self._running.discard(task_id)
        if self.registry.resolve_request(task_id, message.get("result") or {}):
            return
        task = self.registry.tasks.get(task_id)
        if task is None:
            return
        result = message.get("result") or {}
        succeeded = bool(result.get("ok"))
        if task.status == TaskStatus.CANCELLED.value:
            # cancelled while still waiting for its turn; result is stale
            await self.registry.notify_task(task)
            await self.registry.notify_agents()
            return
        task.finished_at = iso_now()
        if succeeded:
            task.status = TaskStatus.SUCCESS.value
            task.result = result.get("data")
        else:
            error = result.get("error") or {"kind": "error", "message": "unknown error"}
            task.status = (
                TaskStatus.CANCELLED.value
                if error.get("kind") == "cancelled"
                else TaskStatus.FAILED.value
            )
            task.error = error
        if self.session.current_task_id == task_id:
            self.session.current_task_id = next(
                (
                    pending.id
                    for pending in self.session.pending.values()
                    if pending.status == TaskStatus.RUNNING.value
                ),
                None,
            )
        await self.registry.notify_task(task)
        following = (
            self.registry.tasks.get(task.next_task_id) if task.next_task_id else None
        )
        if following is not None:
            if not succeeded:
                await self.skip_chain(following, "skipped: previous step failed")
            elif (
                following.status == TaskStatus.PENDING.value
                and following.id in self.session.pending
            ):
                self._dispatch_now(following)
        await self.registry.notify_agents()

    def _on_task_log(self, message: dict[str, Any]) -> None:
        task = self.registry.tasks.get(str(message.get("task_id", "")))
        if task is None:
            return
        entry = {
            "ts": iso_now(),
            "stream": str(message.get("stream", "info")),
            "text": str(message.get("text", "")),
        }
        task.add_log(entry["text"], entry["stream"])
        asyncio.create_task(self.registry.notify_task(task, entry))

    def _on_task_progress(self, message: dict[str, Any]) -> None:
        task = self.registry.tasks.get(str(message.get("task_id", "")))
        if task is None:
            return
        task.params = {**task.params, "progress": message.get("progress")}
        asyncio.create_task(self.registry.notify_task(task))

    def dispatch(self, task: TaskRecord) -> None:
        self.dispatch_chain([task])

    def dispatch_chain(self, tasks: list[TaskRecord]) -> None:
        """Run steps of one POST sequentially: only the first is sent to the
        agent; each next step is dispatched when the previous one succeeds."""
        if not tasks:
            return
        for task in tasks:
            self.session.pending[task.id] = task
        for current, following in zip(tasks, tasks[1:]):
            current.next_task_id = following.id
        self._dispatch_now(tasks[0])

    def _dispatch_now(self, task: TaskRecord) -> None:
        self.session.pending[task.id] = task
        self.session.current_task_id = task.id
        self._running.add(task.id)
        task.status = TaskStatus.RUNNING.value
        task.started_at = iso_now()
        asyncio.create_task(
            self.session.send(
                {
                    "type": Message.TASK.value,
                    "task_id": task.id,
                    "kind": task.kind,
                    "params": task.params,
                }
            )
        )

    async def skip_chain(self, task: TaskRecord, message: str) -> None:
        while task is not None:
            following = (
                self.registry.tasks.get(task.next_task_id) if task.next_task_id else None
            )
            if task.status == TaskStatus.PENDING.value:
                self.session.pending.pop(task.id, None)
                task.status = TaskStatus.CANCELLED.value
                task.error = {"kind": "cancelled", "message": message}
                task.finished_at = iso_now()
                await self.registry.notify_task(task)
            task = following

    async def cancel_waiting(self, task: TaskRecord) -> None:
        """Cancel a step that has not been sent to the agent yet."""
        self.session.pending.pop(task.id, None)
        task.status = TaskStatus.CANCELLED.value
        task.error = {"kind": "cancelled", "message": "cancelled by operator"}
        task.finished_at = iso_now()
        await self.registry.notify_task(task)
        following = (
            self.registry.tasks.get(task.next_task_id) if task.next_task_id else None
        )
        if following is not None:
            await self.skip_chain(following, "skipped: previous step cancelled")
        await self.registry.notify_agents()
        asyncio.create_task(self.registry.notify_task(task))
