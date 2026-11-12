from __future__ import annotations

import struct
from enum import Enum
from typing import Any

PROTOCOL_VERSION = 1

# Screen frames travel as binary WebSocket messages. agent -> server carries a
# 12 byte header followed by a JPEG; server -> GUI prepends the agent id so a
# single GUI socket can demultiplex several concurrent streams.
SCREEN_FRAME_HEADER = struct.Struct(">III")  # seq, width, height
SCREEN_FRAME_TAG = 1


class Message(str, Enum):
    HELLO = "hello"
    WELCOME = "welcome"
    HEARTBEAT = "heartbeat"
    TASK = "task"
    TASK_CANCEL = "task_cancel"
    TASK_LOG = "task_log"
    TASK_PROGRESS = "task_progress"
    TASK_RESULT = "task_result"
    STATUS = "status"
    AGENT_STATE = "agent_state"
    GUI_HELLO = "gui_hello"
    SCREEN_START = "screen_start"
    SCREEN_STOP = "screen_stop"
    SCREEN_INFO = "screen_info"
    SCREEN_STATE = "screen_state"
    SCREEN_WATCH = "screen_watch"
    SCREEN_UNWATCH = "screen_unwatch"
    SCREEN_WATCH_OK = "screen_watch_ok"


class TaskStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"


TASK_KINDS: tuple[str, ...] = (
    "agent_info",
    "prefect_info",
    "sync_files",
    "install_deps",
    "list_projects",
    "browse_files",
    "read_file",
    "write_file",
    "list_logs",
    "read_log",
    "delete_path",
    "ensure_work_pool",
    "start_worker",
    "stop_worker",
    "list_workers",
    "deploy_flow",
    "undeploy_flow",
    "pause_deployment",
    "resume_deployment",
    "trigger_deployment",
    "list_deployments",
    "list_flow_runs",
    "screenshot",
)


class TaskCancelled(Exception):
    pass


def ok(data: Any = None) -> dict[str, Any]:
    return {"ok": True, "data": data}


def fail(message: str, kind: str = "error", detail: Any = None) -> dict[str, Any]:
    return {"ok": False, "error": {"kind": kind, "message": str(message), "detail": detail}}


def pack_screen_frame(seq: int, width: int, height: int, jpeg: bytes) -> bytes:
    return SCREEN_FRAME_HEADER.pack(seq, width, height) + jpeg


def unpack_screen_frame(data: bytes) -> tuple[int, int, int, bytes]:
    if len(data) <= SCREEN_FRAME_HEADER.size:
        return 0, 0, 0, data
    seq, width, height = SCREEN_FRAME_HEADER.unpack_from(data)
    return seq, width, height, data[SCREEN_FRAME_HEADER.size :]


def pack_gui_frame(agent_id: str, frame: bytes) -> bytes:
    raw = agent_id.encode("utf-8")[:255]
    return bytes((SCREEN_FRAME_TAG, len(raw))) + raw + frame
