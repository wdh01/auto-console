from __future__ import annotations

import asyncio
import contextlib
import json
import random
import traceback
from pathlib import Path
from typing import Any

import websockets

from ..config import AgentConfig
from ..fsutil import iso_now
from ..protocol import Message, PROTOCOL_VERSION, TaskCancelled, fail, ok, pack_screen_frame
from .handlers import TaskContext, TaskHandlers
from .prefect_ops import PrefectOps
from .screen import ScreenStream, capture_jpeg, list_monitors, save_jpeg


def ws_url(server_url: str, path: str, token: str) -> str:
    base = server_url.rstrip("/")
    if base.startswith("https://"):
        base = "wss://" + base[len("https://") :]
    elif base.startswith("http://"):
        base = "ws://" + base[len("http://") :]
    separator = "&" if "?" in path else "?"
    return f"{base}{path}{separator}token={token}"


class AgentClient:
    def __init__(self, config: AgentConfig) -> None:
        self.config = config
        self.agent_id = self._load_agent_id()
        self.prefect = PrefectOps(config, printer=self._prefect_printer)
        self.handlers = TaskHandlers(config, self.prefect)
        self.loop: asyncio.AbstractEventLoop | None = None
        self._outbox: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        self._frames: asyncio.Queue[bytes] = asyncio.Queue(maxsize=1)
        self._screen: ScreenStream | None = None
        self._send_lock = asyncio.Lock()
        self._cancelled: set[str] = set()
        self._running: dict[str, asyncio.Task[Any]] = {}
        self._stopping = False

    def _load_agent_id(self) -> str:
        state_dir = Path.home() / ".autoconsole"
        state_dir.mkdir(parents=True, exist_ok=True)
        state_file = state_dir / "agent_id"
        if state_file.exists():
            value = state_file.read_text(encoding="utf-8").strip()
            if value:
                return value
        import uuid

        agent_id = uuid.uuid4().hex[:16]
        state_file.write_text(agent_id, encoding="utf-8")
        return agent_id

    def log(self, text: str, stream: str = "info") -> None:
        print(f"[autoconsole] {text}", flush=True)

    def _prefect_printer(self, stream: str, text: str) -> None:
        self.emit({"type": Message.STATUS.value, "note": text, "stream": stream})

    def emit(self, message: dict[str, Any]) -> None:
        loop = self.loop
        if loop is None or loop.is_closed():
            return
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(self._outbox.put_nowait, message)

    async def run(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.config.ensure_dirs()
        self.log(f"work dir: {self.config.work_dir}")
        try:
            self.prefect.start()
            self.log(f"prefect runtime ready ({self.prefect.prefect_version()})")
        except Exception as exc:
            self.log(f"warning: prefect runtime unavailable: {exc}")
        delay = self.config.reconnect_min_delay
        try:
            while not self._stopping:
                try:
                    await self._session()
                    delay = self.config.reconnect_min_delay
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.log(f"connection lost: {exc!r}; retry in {delay:.1f}s")
                    await asyncio.sleep(delay + random.uniform(0, 0.5))
                    delay = min(self.config.reconnect_max_delay, delay * 1.8)
        finally:
            self.prefect.stop()

    async def _session(self) -> None:
        url = ws_url(self.config.server_url, "/ws/agent", self.config.token)
        self.log(f"connecting to {self.config.server_url}")
        async with websockets.connect(
            url, max_size=None, ping_interval=20, ping_timeout=20, open_timeout=20
        ) as websocket:
            await websocket.send(
                json.dumps(
                    {
                        "type": Message.HELLO.value,
                        "protocol": PROTOCOL_VERSION,
                        "agent_id": self.agent_id,
                        "name": self.config.name,
                        "info": self.prefect.info(),
                    }
                )
            )
            self.log("connected")
            try:
                async with asyncio.TaskGroup() as group:
                    group.create_task(self._writer(websocket))
                    group.create_task(self._frame_writer(websocket))
                    group.create_task(self._heartbeat(websocket))
                    group.create_task(self._reader(websocket))
            except BaseExceptionGroup as group_error:
                for exc in group_error.exceptions:
                    if isinstance(exc, asyncio.CancelledError):
                        continue
                    raise exc from None
                raise
            finally:
                await self._stop_screen()

    async def _writer(self, websocket: Any) -> None:
        while True:
            message = await self._outbox.get()
            if message is None:
                return
            try:
                payload = json.dumps(message, default=self._coercer(message))
            except (TypeError, ValueError) as exc:
                self.log(f"dropping unserializable {message.get('type')!r} message: {exc}", "error")
                continue
            async with self._send_lock:
                await websocket.send(payload)

    async def _frame_writer(self, websocket: Any) -> None:
        while True:
            frame = await self._frames.get()
            async with self._send_lock:
                await websocket.send(frame)

    def _coercer(self, message: dict[str, Any]) -> Any:
        def coerce(value: Any) -> str:
            self.log(
                f"coerced {type(value).__name__} to str in "
                f"{message.get('type')!r} {sorted(message)}",
                "warn",
            )
            return str(value)

        return coerce

    async def _heartbeat(self, websocket: Any) -> None:
        while True:
            await asyncio.sleep(self.config.heartbeat_interval)
            await websocket.send(
                json.dumps(
                    {
                        "type": Message.HEARTBEAT.value,
                        "state": self._state(),
                        "info": self.prefect.info(),
                        "time": iso_now(),
                    }
                )
            )

    def _state(self) -> dict[str, Any]:
        return {
            "projects": self.handlers.list_project_names(),
            "work_dir": str(self.config.work_dir),
            "prefect": self.prefect.prefect_version(),
            "api_url": self.prefect.api_url(),
            "running_tasks": sorted(self._running),
            "workers": self.prefect.local_workers(),
            "time": iso_now(),
        }

    async def _reader(self, websocket: Any) -> None:
        async for raw in websocket:
            try:
                message = json.loads(raw)
            except ValueError:
                continue
            await self._on_message(message)
        raise ConnectionError("server closed the connection")

    async def _on_message(self, message: dict[str, Any]) -> None:
        kind = message.get("type")
        if kind == Message.WELCOME.value:
            server_agent_id = message.get("agent_id")
            if server_agent_id and server_agent_id != self.agent_id:
                self.log(f"server assigned agent id {server_agent_id}")
            return
        if kind == Message.TASK.value:
            await self._start_task(message)
        elif kind == Message.SCREEN_START.value:
            await self._start_screen(message)
        elif kind == Message.SCREEN_STOP.value:
            await self._stop_screen()
        elif kind == Message.TASK_CANCEL.value:
            task_id = str(message.get("task_id", ""))
            self._cancelled.add(task_id)
            task = self._running.get(task_id)
            if task is not None and not task.done():
                self._send_log(task_id, f"cancel requested for task {task_id}", "warn")

    def _send_log(self, task_id: str, text: str, stream: str = "info") -> None:
        self.emit(
            {
                "type": Message.TASK_LOG.value,
                "task_id": task_id,
                "stream": stream,
                "text": text,
            }
        )

    def _screen_error(self, stream_id: str, message: str) -> None:
        self.emit(
            {
                "type": Message.SCREEN_STATE.value,
                "state": "error",
                "stream_id": stream_id,
                "message": message,
            }
        )

    async def _start_screen(self, message: dict[str, Any]) -> None:
        stream_id = str(message.get("stream_id") or "")
        params = dict(message.get("params") or {})
        await self._stop_screen()
        if not self.config.screen_enabled:
            self._screen_error(stream_id, "screen capture is disabled in agent.conf")
            return
        source = str(params.get("source") or "desktop")
        if source != "desktop":
            self._screen_error(stream_id, f"unsupported screen source: {source}")
            return
        try:
            monitors = await asyncio.to_thread(list_monitors)
        except Exception as exc:
            self._screen_error(stream_id, f"{type(exc).__name__}: {exc}")
            return
        self.emit(
            {
                "type": Message.SCREEN_INFO.value,
                "stream_id": stream_id,
                "monitors": monitors,
            }
        )
        defaults = {
            "fps": self.config.screen_fps,
            "quality": self.config.screen_quality,
            "max_width": self.config.screen_max_width,
        }
        stream = ScreenStream(
            params,
            defaults,
            on_frame=self._queue_frame,
            on_event=self.emit,
            stream_id=stream_id,
        )
        self._screen = stream
        stream.start()
        self.log(
            f"screen stream {stream_id[:8]} started "
            f"({stream.params['fps']:g} fps, q{stream.params['quality']}, "
            f"{stream.params['max_width']}px)"
        )

    async def _stop_screen(self) -> None:
        stream, self._screen = self._screen, None
        if stream is None:
            return
        await asyncio.to_thread(stream.stop)
        self.log("screen stream stopped")

    def _queue_frame(self, jpeg: bytes, seq: int, width: int, height: int) -> None:
        """Runs on the capture thread; hand the frame to the event loop."""
        payload = pack_screen_frame(seq, width, height, jpeg)
        loop = self.loop
        if loop is None or loop.is_closed():
            return
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(self._push_frame, payload)

    def _push_frame(self, payload: bytes) -> None:
        # Latest frame wins: a slow link must not build up a backlog.
        while self._frames.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                self._frames.get_nowait()
        with contextlib.suppress(asyncio.QueueFull):
            self._frames.put_nowait(payload)

    async def _start_task(self, message: dict[str, Any]) -> None:
        task_id = str(message.get("task_id", ""))
        kind = str(message.get("kind", ""))
        params = dict(message.get("params") or {})
        self._cancelled.discard(task_id)
        task = asyncio.create_task(self._run_task(task_id, kind, params), name=f"task-{task_id[:8]}")
        self._running[task_id] = task
        task.add_done_callback(lambda _t, tid=task_id: self._running.pop(tid, None))

    async def _run_task(self, task_id: str, kind: str, params: dict[str, Any]) -> None:
        ctx = TaskContext(
            task_id=task_id,
            params=params,
            log=lambda text, stream="info": self._send_log(task_id, text, stream),
            progress=lambda progress: self.emit(
                {
                    "type": Message.TASK_PROGRESS.value,
                    "task_id": task_id,
                    "progress": progress,
                }
            ),
            is_cancelled=lambda: task_id in self._cancelled,
        )
        result: dict[str, Any]
        try:
            handler = self.handlers.resolve(kind)
            data = await handler(ctx)
            result = ok(data)
        except TaskCancelled as exc:
            result = fail(str(exc), kind="cancelled")
        except asyncio.CancelledError:
            result = fail("agent shutting down", kind="cancelled")
            raise
        except Exception as exc:
            detail = traceback.format_exc(limit=8)
            result = fail(f"{type(exc).__name__}: {exc}", kind=type(exc).__name__, detail=detail)
            self._send_log(task_id, detail.strip(), "error")
            if self.config.screenshot_on_error and kind not in (
                "screenshot",
                "list_logs",
                "read_log",
            ):
                screenshot = await self._failure_screenshot(task_id)
                if screenshot:
                    result["error"]["screenshot"] = screenshot
                    self._send_log(task_id, f"failure screenshot: {screenshot}", "warn")
        finally:
            self._cancelled.discard(task_id)
        self.emit(
            {
                "type": Message.TASK_RESULT.value,
                "task_id": task_id,
                "result": result,
            }
        )

    async def _failure_screenshot(self, task_id: str) -> str | None:
        if not self.config.screen_enabled:
            return None
        try:
            jpeg, _width, _height = await asyncio.to_thread(
                capture_jpeg,
                0,
                self.config.screen_max_width,
                self.config.screen_quality,
            )
            path = await asyncio.to_thread(save_jpeg, jpeg, f"{task_id}.jpg")
            return str(path)
        except Exception as exc:
            self.log(f"failure screenshot unavailable: {type(exc).__name__}: {exc}", "warn")
            return None

    async def stop(self) -> None:
        self._stopping = True
        for task in list(self._running.values()):
            task.cancel()
        self.emit({"type": Message.HEARTBEAT.value, "state": self._state()})