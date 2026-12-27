"""In-process notifications for the combined Render service."""

import asyncio
import threading

_lock = threading.Lock()
_listeners: dict[str, tuple[asyncio.AbstractEventLoop, asyncio.Event]] = {}


def register(name: str) -> asyncio.Event:
    event = asyncio.Event()
    with _lock:
        _listeners[name] = (asyncio.get_running_loop(), event)
    return event


def unregister(name: str) -> None:
    with _lock:
        _listeners.pop(name, None)


def notify(name: str) -> None:
    with _lock:
        listener = _listeners.get(name)
    if listener is not None:
        loop, event = listener
        if not loop.is_closed():
            try:
                loop.call_soon_threadsafe(event.set)
            except RuntimeError:
                pass
