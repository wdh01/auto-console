from __future__ import annotations

import contextlib
import secrets
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ENV_PREFIX = "AUTOCONSOLE_"

# The AutoConsole project root: everything AutoConsole owns (runtime, data,
# synced scripts) lives next to the package so a copied folder just works.
APP_ROOT = Path(__file__).resolve().parents[1]


def env_str(name: str, default: str = "") -> str:
    import os

    value = os.environ.get(ENV_PREFIX + name)
    return default if value is None else value


def env_int(name: str, default: int) -> int:
    import os

    raw = os.environ.get(ENV_PREFIX + name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def env_path(name: str, default: Path) -> Path:
    raw = env_str(name, "")
    return Path(raw) if raw else default


def env_bool(name: str, default: bool) -> bool:
    raw = env_str(name, "").strip().lower()
    if not raw:
        return default
    return raw not in ("0", "false", "no", "off")


def parse_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if not text:
        return default
    return text not in ("0", "false", "no", "off")


def load_agent_conf(path: Path | None = None) -> dict[str, str]:
    """Read an optional ``agent.conf`` so one-click starts need no arguments.

    Lines look like ``key = value``; ``#`` starts a comment. Unknown keys are
    ignored so the file can carry notes.
    """
    conf_path = path or (APP_ROOT / "agent.conf")
    values: dict[str, str] = {}
    if not conf_path.is_file():
        return values
    try:
        text = conf_path.read_text(encoding="utf-8-sig")
    except OSError:
        return values
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith(("#", ";")):
            continue
        key, sep, value = line.partition("=")
        if not sep:
            continue
        values[key.strip().lower()] = value.strip().strip('"').strip("'")
    return values


DEFAULT_EXCLUDES = [
    "__pycache__/",
    "*.pyc",
    "*.pyo",
    ".git/",
    ".hg/",
    ".svn/",
    ".venv/",
    "venv/",
    "env/",
    "*/.venv/",
    "*/venv/",
    "node_modules/",
    ".mypy_cache/",
    ".pytest_cache/",
    ".ruff_cache/",
    ".idea/",
    ".vscode/",
    ".prefect/",
    ".ipynb_checkpoints/",
    "Thumbs.db",
    ".DS_Store",
]


@dataclass
class ServerConfig:
    host: str = "0.0.0.0"
    port: int = 8787
    token: str = ""
    data_dir: Path = field(default_factory=lambda: APP_ROOT / "data")
    log_limit: int = 4000
    task_history: int = 500
    max_upload_bytes: int = 2 * 1024 * 1024 * 1024
    cors_origins: list[str] = field(default_factory=list)

    @property
    def artifacts_dir(self) -> Path:
        return self.data_dir / "artifacts"

    def resolve(self) -> "ServerConfig":
        self.host = env_str("HOST", self.host)
        self.port = env_int("PORT", self.port)
        token = env_str("TOKEN", self.token)
        self.token = token
        self.data_dir = env_path("DATA_DIR", self.data_dir).expanduser().resolve()
        self.max_upload_bytes = env_int(
            "MAX_UPLOAD_BYTES", self.max_upload_bytes
        )
        return self

    def ensure_dirs(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.artifacts_dir.mkdir(parents=True, exist_ok=True)

    def load_or_create_token(self) -> str:
        if self.token:
            return self.token
        token_file = self.data_dir / "token.txt"
        if token_file.exists():
            self.token = token_file.read_text(encoding="utf-8").strip()
            if self.token:
                return self.token
        self.token = secrets.token_urlsafe(24)
        token_file.write_text(self.token, encoding="utf-8")
        try:
            token_file.chmod(0o600)
        except OSError:
            pass
        return self.token


def _token_file_value() -> str:
    """Fall back to the control server's generated token when copying a folder."""
    for candidate in (APP_ROOT / "data" / "token.txt", APP_ROOT / "token.txt"):
        try:
            if candidate.is_file():
                value = candidate.read_text(encoding="utf-8-sig").strip()
                if value:
                    return value
        except OSError:
            continue
    return ""


DEFAULT_PIP_INDEX_URL = "https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple"


@dataclass
class AgentConfig:
    server_url: str = "http://127.0.0.1:8787"
    token: str = ""
    name: str = ""
    prefect_api_url: str = ""
    prefect_api_key: str = ""
    prefect_profile: str = ""
    prefect_extra_env: dict[str, str] = field(default_factory=dict)
    work_dir: Path = field(default_factory=lambda: APP_ROOT / "Scripts")
    pip_index_url: str = DEFAULT_PIP_INDEX_URL
    max_preview_bytes: int = 512 * 1024
    max_upload_bytes: int = 4 * 1024 * 1024 * 1024
    default_work_pool: str = "autoconsole"
    default_worker_type: str = "process"
    default_worker_limit: int = 0
    excludes: list[str] = field(default_factory=lambda: list(DEFAULT_EXCLUDES))
    reconnect_min_delay: float = 1.0
    reconnect_max_delay: float = 20.0
    heartbeat_interval: float = 15.0
    screen_enabled: bool = True
    screen_fps: float = 2.0
    screen_quality: int = 55
    screen_max_width: int = 1280
    screenshot_on_error: bool = True

    def resolve(self) -> "AgentConfig":
        import os
        import socket

        conf = load_agent_conf()
        for key, attr in (
            ("server", "server_url"),
            ("token", "token"),
            ("name", "name"),
            ("work_dir", "work_dir"),
            ("pip_index_url", "pip_index_url"),
            ("prefect_api_url", "prefect_api_url"),
            ("prefect_api_key", "prefect_api_key"),
            ("prefect_profile", "prefect_profile"),
            ("work_pool", "default_work_pool"),
            ("worker_type", "default_worker_type"),
        ):
            if conf.get(key):
                setattr(self, attr, conf[key])
        if conf.get("worker_limit"):
            with contextlib.suppress(ValueError):
                self.default_worker_limit = int(conf["worker_limit"])
        if conf.get("screen_enabled"):
            self.screen_enabled = parse_bool(conf["screen_enabled"], True)
        if conf.get("screenshot_on_error"):
            self.screenshot_on_error = parse_bool(conf["screenshot_on_error"], True)
        if conf.get("screen_fps"):
            with contextlib.suppress(ValueError):
                self.screen_fps = float(conf["screen_fps"])
        if conf.get("screen_quality"):
            with contextlib.suppress(ValueError):
                self.screen_quality = int(conf["screen_quality"])
        if conf.get("screen_max_width"):
            with contextlib.suppress(ValueError):
                self.screen_max_width = int(conf["screen_max_width"])

        self.server_url = env_str("SERVER_URL", self.server_url).rstrip("/")
        self.token = env_str("TOKEN", self.token)
        if not self.token:
            self.token = _token_file_value()
        if not self.name:
            self.name = env_str("NAME", "") or socket.gethostname()
        self.prefect_api_url = env_str("PREFECT_API_URL", self.prefect_api_url)
        self.prefect_api_key = env_str("PREFECT_API_KEY", self.prefect_api_key)
        self.prefect_profile = env_str("PREFECT_PROFILE", self.prefect_profile)
        self.work_dir = Path(env_path("WORK_DIR", self.work_dir)).expanduser().resolve()
        self.pip_index_url = env_str("PIP_INDEX_URL", self.pip_index_url)
        self.default_work_pool = env_str("WORK_POOL", self.default_work_pool)
        self.default_worker_limit = env_int("WORKER_LIMIT", self.default_worker_limit)
        self.screen_enabled = env_bool("SCREEN_ENABLED", self.screen_enabled)
        self.screenshot_on_error = env_bool("SCREENSHOT_ON_ERROR", self.screenshot_on_error)
        with contextlib.suppress(ValueError):
            self.screen_fps = float(env_str("SCREEN_FPS", str(self.screen_fps)))
        self.screen_quality = env_int("SCREEN_QUALITY", self.screen_quality)
        self.screen_max_width = env_int("SCREEN_MAX_WIDTH", self.screen_max_width)
        env_json = env_str("PREFECT_EXTRA_ENV", "")
        if env_json:
            import json

            try:
                parsed = json.loads(env_json)
                if isinstance(parsed, dict):
                    self.prefect_extra_env.update({str(k): str(v) for k, v in parsed.items()})
            except ValueError:
                pass
        if self.prefect_api_url:
            os.environ.setdefault("PREFECT_API_URL", self.prefect_api_url)
        return self

    def ensure_dirs(self) -> None:
        self.work_dir.mkdir(parents=True, exist_ok=True)

    def to_dict(self) -> dict[str, Any]:
        return {
            "server_url": self.server_url,
            "name": self.name,
            "prefect_api_url": self.prefect_api_url,
            "prefect_profile": self.prefect_profile,
            "work_dir": str(self.work_dir),
            "pip_index_url": self.pip_index_url,
            "default_work_pool": self.default_work_pool,
            "default_worker_type": self.default_worker_type,
            "default_worker_limit": self.default_worker_limit,
            "max_preview_bytes": self.max_preview_bytes,
            "screen_enabled": self.screen_enabled,
            "screen_fps": self.screen_fps,
            "screen_quality": self.screen_quality,
            "screen_max_width": self.screen_max_width,
            "screenshot_on_error": self.screenshot_on_error,
        }