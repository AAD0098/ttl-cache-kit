"""Thread-safe in-memory TTL cache with invalidation support."""

from __future__ import annotations

import threading
import time
from typing import Any, Callable


class TTLCache:
    """Small key-value cache supporting per-entry TTL and explicit invalidation."""

    def __init__(self, default_ttl: float = 60.0, clock: Callable[[], float] = time.monotonic) -> None:
        if default_ttl <= 0:
            raise ValueError("default_ttl must be positive")
        self._default_ttl = default_ttl
        self._clock = clock
        self._entries: dict[str, tuple[Any, float]] = {}
        self._lock = threading.RLock()

    def set(self, key: str, value: Any, ttl: float | None = None) -> None:
        effective_ttl = self._default_ttl if ttl is None else ttl
        if effective_ttl <= 0:
            self.delete(key)
            return
        expires_at = self._clock() + effective_ttl
        with self._lock:
            self._entries[key] = (value, expires_at)

    def get(self, key: str, default: Any = None) -> Any:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return default
            value, expires_at = entry
            if self._clock() >= expires_at:
                del self._entries[key]
                return default
            return value

    def delete(self, key: str) -> None:
        with self._lock:
            self._entries.pop(key, None)

    def invalidate_prefix(self, prefix: str) -> int:
        with self._lock:
            keys = [k for k in self._entries if k.startswith(prefix)]
            for key in keys:
                del self._entries[key]
            return len(keys)

    def get_or_load(self, key: str, loader: Callable[[], Any], ttl: float | None = None) -> Any:
        sentinel = object()
        cached = self.get(key, default=sentinel)
        if cached is not sentinel:
            return cached
        value = loader()
        self.set(key, value, ttl=ttl)
        return value
