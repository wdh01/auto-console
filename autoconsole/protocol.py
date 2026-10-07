from __future__ import annotations

from enum import Enum
from typing import Any

PROTOCOL_VERSION = 1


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
)


class TaskCancelled(Exception):
    pass


def ok(data: Any = None) -> dict[str, Any]:
    return {"ok": True, "data": data}


def fail(message: str, kind: str = "error", detail: Any = None) -> dict[str, Any]:
    return {"ok": False, "error": {"kind": kind, "message": str(message), "detail": detail}}