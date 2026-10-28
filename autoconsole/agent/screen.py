"""Screen capture helpers for the AutoConsole agent.

Only JPEG snapshots are produced: the control console renders them as a slow
(1-5 fps) monitor stream, which is enough to see whether an automation is
running and cheap enough to ride on the existing agent WebSocket. Nothing here
injects input, so a watched machine stays strictly read-only.

``mss`` and ``Pillow`` are imported lazily so the rest of the agent keeps
working on machines where the optional capture stack is missing.
"""

from __future__ import annotations

import ctypes
import ctypes.wintypes
import io
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable

MIN_FPS = 0.5
MAX_FPS = 10.0
MIN_QUALITY = 25
MAX_QUALITY = 90
MIN_WIDTH = 320
MAX_WIDTH = 1920
RETRY_DELAY = 1.5

WTS_CONNECT_STATES = {
    0: "active",
    1: "connected",
    2: "connect_query",
    3: "shadow",
    4: "disconnected",
    5: "idle",
    6: "listen",
    7: "reset",
    8: "down",
    9: "init",
}


class ScreenUnavailable(RuntimeError):
    pass


def _import_backend() -> tuple[Any, Any]:
    try:
        import mss  # type: ignore[import-not-found]
        from PIL import Image  # type: ignore[import-not-found]
    except Exception as exc:  # pragma: no cover - depends on the bundled runtime
        raise ScreenUnavailable(
            "screen capture needs the 'mss' and 'pillow' packages "
            f"(import failed: {type(exc).__name__}: {exc})"
        ) from exc
    return mss, Image


def _set_dpi_awareness() -> None:
    """Without this, 125%/150% scaled desktops come back cropped or blurry."""
    if sys.platform != "win32":
        return
    try:
        ctypes.windll.shcore.SetProcessDpiAwareness(2)  # type: ignore[attr-defined]
        return
    except Exception:
        pass
    try:
        ctypes.windll.user32.SetProcessDPIAware()  # type: ignore[attr-defined]
    except Exception:
        pass


def _open_mss() -> Any:
    mss, _ = _import_backend()
    factory = getattr(mss, "MSS", None) or getattr(mss, "mss")
    return factory()


def monitors_to_dicts(monitors: list[dict[str, Any]]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for index, item in enumerate(monitors):
        label = "全部屏幕" if index == 0 else str(item.get("name") or f"显示器 {index}")
        result.append(
            {
                "index": index,
                "label": label,
                "width": int(item.get("width", 0)),
                "height": int(item.get("height", 0)),
                "primary": bool(item.get("is_primary", index == 1)),
            }
        )
    return result


def monitor_signature(monitors: list[dict[str, Any]]) -> tuple[Any, ...]:
    return tuple(
        (
            int(item.get("left", 0)),
            int(item.get("top", 0)),
            int(item.get("width", 0)),
            int(item.get("height", 0)),
            str(item.get("name") or ""),
        )
        for item in monitors
    )


def session_snapshot() -> dict[str, Any]:
    """Best-effort view of the Windows session this process lives in.

    Used to explain capture failures: an RDP session that is minimized keeps
    reporting ``active`` while its display surface stops producing frames, so we
    fall back to a generic "display unavailable" hint in that case.
    """
    if sys.platform != "win32":
        return {}
    info: dict[str, Any] = {}
    try:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.ProcessIdToSessionId.argtypes = [
            ctypes.wintypes.DWORD,
            ctypes.POINTER(ctypes.wintypes.DWORD),
        ]
        kernel32.ProcessIdToSessionId.restype = ctypes.wintypes.BOOL
        session_id = ctypes.wintypes.DWORD()
        if kernel32.ProcessIdToSessionId(
            kernel32.GetCurrentProcessId(), ctypes.byref(session_id)
        ):
            info["session_id"] = int(session_id.value)
            wtsapi32 = ctypes.WinDLL("wtsapi32", use_last_error=True)
            wtsapi32.WTSQuerySessionInformationW.argtypes = [
                ctypes.wintypes.HANDLE,
                ctypes.wintypes.DWORD,
                ctypes.c_int,
                ctypes.POINTER(ctypes.wintypes.LPWSTR),
                ctypes.POINTER(ctypes.wintypes.DWORD),
            ]
            wtsapi32.WTSQuerySessionInformationW.restype = ctypes.wintypes.BOOL
            wtsapi32.WTSFreeMemory.argtypes = [ctypes.c_void_p]
            buffer = ctypes.wintypes.LPWSTR()
            size = ctypes.wintypes.DWORD()
            if wtsapi32.WTSQuerySessionInformationW(
                0, session_id.value, 8, ctypes.byref(buffer), ctypes.byref(size)
            ):
                try:
                    state = ctypes.cast(
                        buffer, ctypes.POINTER(ctypes.c_int)
                    ).contents.value
                    info["session_state"] = WTS_CONNECT_STATES.get(
                        state, f"unknown({state})"
                    )
                finally:
                    wtsapi32.WTSFreeMemory(ctypes.cast(buffer, ctypes.c_void_p))
    except Exception:
        pass
    try:
        user32 = ctypes.WinDLL("user32", use_last_error=True)
        user32.OpenInputDesktop.argtypes = [
            ctypes.wintypes.DWORD,
            ctypes.wintypes.BOOL,
            ctypes.wintypes.DWORD,
        ]
        user32.OpenInputDesktop.restype = ctypes.wintypes.HANDLE
        user32.CloseDesktop.argtypes = [ctypes.wintypes.HANDLE]
        desktop = user32.OpenInputDesktop(0, False, 0x0001)  # DESKTOP_READOBJECTS
        if desktop:
            info["desktop"] = "default"
            user32.CloseDesktop(desktop)
        else:
            info["desktop"] = "secure"
    except Exception:
        pass
    return info


def explain_capture_failure(exc: BaseException) -> tuple[str, str]:
    """Return ``(reason, human message)`` for a failed grab."""
    detail = f"{type(exc).__name__}: {exc}"
    session = session_snapshot()
    if session.get("session_state") == "disconnected":
        return "session_disconnected", f"远程会话已断开，无法抓屏（{detail}）"
    if session.get("desktop") == "secure":
        return "locked", f"机器已锁屏或处于安全桌面，无法抓屏（{detail}）"
    return (
        "display_unavailable",
        "显示表面不可用：RDP 窗口最小化、锁屏或显示器休眠。请还原远程桌面窗口，"
        f"画面会自动继续（{detail}）",
    )


def list_monitors() -> list[dict[str, Any]]:
    """Return ``mss`` monitor descriptors as UI friendly dicts.

    Index 0 is the virtual "all screens" area, 1..n are physical monitors, which
    matches the indices accepted by :func:`capture_jpeg`.
    """
    _set_dpi_awareness()
    sct = _open_mss()
    try:
        monitors = list(sct.monitors)
    finally:
        with_close = getattr(sct, "close", None)
        if with_close:
            with_close()
    return monitors_to_dicts(monitors)


def clamp_params(params: dict[str, Any], defaults: dict[str, Any]) -> dict[str, Any]:
    fps = float(params.get("fps") or defaults.get("fps") or 2.0)
    quality = int(params.get("quality") or defaults.get("quality") or 55)
    max_width = int(params.get("max_width") or defaults.get("max_width") or 1280)
    monitor = int(params.get("monitor") if params.get("monitor") is not None else 0)
    return {
        "fps": max(MIN_FPS, min(MAX_FPS, fps)),
        "quality": max(MIN_QUALITY, min(MAX_QUALITY, quality)),
        "max_width": max(MIN_WIDTH, min(MAX_WIDTH, max_width)),
        "monitor": max(0, monitor),
    }


def _encode(shot: Any, Image: Any, max_width: int, quality: int) -> tuple[bytes, int, int]:
    image = Image.frombytes("RGB", shot.size, shot.bgra, "raw", "BGRX")
    if image.width > max_width:
        height = max(1, round(image.height * max_width / image.width))
        image = image.resize((max_width, height), Image.BILINEAR)
    buffer = io.BytesIO()
    image.save(buffer, "JPEG", quality=quality, optimize=False)
    return buffer.getvalue(), image.width, image.height


def capture_jpeg(
    monitor: int = 0,
    max_width: int = 1280,
    quality: int = 55,
) -> tuple[bytes, int, int]:
    """Grab one frame. Blocks the calling thread, use ``asyncio.to_thread``."""
    _set_dpi_awareness()
    geometry = clamp_params(
        {"monitor": monitor, "max_width": max_width, "quality": quality}, {}
    )
    mss, Image = _import_backend()
    sct = _open_mss()
    try:
        monitors = list(sct.monitors)
        index = geometry["monitor"]
        if index >= len(monitors):
            index = 1 if len(monitors) > 1 else 0
        shot = sct.grab(monitors[index])
        return _encode(
            shot,
            Image,
            geometry["max_width"],
            geometry["quality"],
        )
    finally:
        close = getattr(sct, "close", None)
        if close:
            close()


def screenshot_dir() -> Path:
    path = Path.home() / ".autoconsole" / "screenshots"
    path.mkdir(parents=True, exist_ok=True)
    return path


MAX_SCREENSHOTS = 200


def save_jpeg(data: bytes, name: str) -> Path:
    folder = screenshot_dir()
    target = folder / name
    target.write_bytes(data)
    try:
        ordered = sorted(
            folder.glob("*.jpg"), key=lambda item: item.stat().st_mtime, reverse=True
        )
        for stale in ordered[MAX_SCREENSHOTS:]:
            stale.unlink(missing_ok=True)
    except OSError:
        pass
    return target


class ScreenStream:
    """A dedicated capture thread pushing JPEG frames to a callback.

    ``mss`` handles are not thread safe, so one thread owns one handle for the
    whole stream. When a grab fails the backend is torn down and reopened: an
    RDP minimize/disconnect or a resolution switch invalidates both the cached
    GDI device context and the cached monitor geometry, and mss never refreshes
    them by itself. Failures are retried forever, so the stream resumes on its
    own once the display comes back.
    """

    def __init__(
        self,
        params: dict[str, Any],
        defaults: dict[str, Any],
        on_frame: Callable[[bytes, int, int, int], None],
        on_event: Callable[[dict[str, Any]], None],
        stream_id: str = "",
    ) -> None:
        self.params = clamp_params(params, defaults)
        self.stream_id = stream_id
        self._on_frame = on_frame
        self._on_event = on_event
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._seq = 0
        self._streaming = False
        self._paused = False
        self._has_streamed = False
        self._attempts = 0
        self._monitor_signature: tuple[Any, ...] | None = None
        self._last_frame_at: float | None = None

    @property
    def running(self) -> bool:
        return bool(self._thread and self._thread.is_alive())

    def start(self) -> None:
        if self.running:
            return
        self._thread = threading.Thread(
            target=self._run, name="autoconsole-screen", daemon=True
        )
        self._thread.start()

    def stop(self, wait: bool = True) -> None:
        self._stop.set()
        thread = self._thread
        if wait and thread and thread.is_alive():
            thread.join(timeout=5.0)
        self._thread = None

    def _event(self, state: str, **extra: Any) -> None:
        payload = {"type": "screen_state", "state": state, "stream_id": self.stream_id}
        payload.update(extra)
        try:
            self._on_event(payload)
        except Exception:
            pass

    def _publish_monitors(self, monitors: list[dict[str, Any]]) -> None:
        signature = monitor_signature(monitors)
        if signature == self._monitor_signature:
            return
        self._monitor_signature = signature
        try:
            self._on_event(
                {
                    "type": "screen_info",
                    "stream_id": self.stream_id,
                    "monitors": monitors_to_dicts(monitors),
                }
            )
        except Exception:
            pass

    def _pause(self, reason: str, message: str) -> None:
        self._attempts += 1
        # Refresh the overlay every ~6 seconds so the user can see retries are
        # still happening; emit once otherwise to avoid spamming the socket.
        if self._paused and self._attempts % 4 != 0:
            return
        self._paused = True
        self._streaming = False
        self._event(
            "paused",
            reason=reason,
            message=message,
            retry_in=RETRY_DELAY,
            attempt=self._attempts,
            last_frame_at=self._last_frame_at,
            **session_snapshot(),
        )

    @staticmethod
    def _close_backend(sct: Any) -> None:
        close = getattr(sct, "close", None)
        if close:
            try:
                close()
            except Exception:
                pass

    def _open(self) -> tuple[Any, list[dict[str, Any]], int]:
        sct = _open_mss()
        try:
            monitors = list(sct.monitors)
            index = self.params["monitor"]
            if index < 0 or index >= len(monitors):
                index = 1 if len(monitors) > 1 else 0
            return sct, monitors, index
        except Exception:
            self._close_backend(sct)
            raise

    def _run(self) -> None:
        try:
            _, Image = _import_backend()
        except Exception as exc:
            self._event(
                "error",
                reason="backend_missing",
                message=f"{type(exc).__name__}: {exc}",
            )
            return
        _set_dpi_awareness()
        sct: Any = None
        monitors: list[dict[str, Any]] = []
        index = 0
        interval = 1.0 / self.params["fps"]
        try:
            while not self._stop.is_set():
                if sct is None:
                    try:
                        sct, monitors, index = self._open()
                    except Exception as exc:
                        reason, message = explain_capture_failure(exc)
                        self._pause(reason, message)
                        self._stop.wait(RETRY_DELAY)
                        continue
                    self._publish_monitors(monitors)
                started = time.perf_counter()
                try:
                    shot = sct.grab(monitors[index])
                    data, width, height = _encode(
                        shot,
                        Image,
                        self.params["max_width"],
                        self.params["quality"],
                    )
                except Exception as exc:
                    self._close_backend(sct)
                    sct = None
                    reason, message = explain_capture_failure(exc)
                    self._pause(reason, message)
                    self._stop.wait(RETRY_DELAY)
                    continue
                if not self._streaming:
                    recovered = self._has_streamed
                    self._streaming = True
                    self._has_streamed = True
                    self._paused = False
                    self._attempts = 0
                    self._event(
                        "streaming",
                        monitor=index,
                        width=width,
                        height=height,
                        fps=self.params["fps"],
                        quality=self.params["quality"],
                        max_width=self.params["max_width"],
                        recovered=recovered,
                    )
                self._seq += 1
                self._last_frame_at = time.time()
                try:
                    self._on_frame(data, self._seq, width, height)
                except Exception:
                    pass
                remaining = interval - (time.perf_counter() - started)
                if remaining > 0:
                    self._stop.wait(remaining)
        except Exception as exc:
            reason, message = explain_capture_failure(exc)
            self._event("error", reason=reason, message=message)
        finally:
            if sct is not None:
                self._close_backend(sct)
