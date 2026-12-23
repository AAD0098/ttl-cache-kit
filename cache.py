"""Thread-safe in-memory TTL cache with invalidation support."""

from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import Future
from types import MappingProxyType
from contextlib import contextmanager
from functools import wraps
import math
import inspect
import threading
import time
from typing import Any, Callable


class TTLCache:
    """Small key-value cache supporting per-entry TTL and explicit invalidation."""

    def __init__(
        self,
        default_ttl: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        *,
        max_size: int | None = None,
    ) -> None:
        if max_size is not None and (type(max_size) is not int or max_size < 1):
            raise ValueError("max_size must be a positive integer")
        self._max_size = max_size
        if default_ttl <= 0:
            raise ValueError("default_ttl must be positive")
        self._default_ttl = default_ttl
        self._clock = clock
        self._entries: OrderedDict[object, tuple[Any, float]] = OrderedDict()
        self._lock = threading.RLock()
        self._loading: dict[object, tuple[int, Future]] = {}
        self.reset_stats()

    def reset_stats(self):
        with self._lock:
            self._counts = dict(hits=0, misses=0, expirations=0, invalidations=0, evictions=0)

    def _purge(self):
        now = self._clock()
        expired = [k for k, (_, deadline) in self._entries.items() if deadline <= now]
        for key in expired:
            del self._entries[key]
        self._counts["expirations"] += len(expired)
        return len(expired)

    def purge_expired(self):
        """Safe to schedule periodically from a worker owned by the caller."""
        with self._lock:
            return self._purge()

    @contextmanager
    def background_purge(self, interval):
        """Use with cache.background_purge(seconds) to scope a cleanup worker."""
        if not math.isfinite(interval) or interval <= 0:
            raise ValueError("interval must be finite and positive")
        stop = threading.Event()

        def worker():
            while not stop.wait(interval):
                self.purge_expired()

        thread = threading.Thread(target=worker, daemon=True)
        thread.start()
        try:
            yield self
        finally:
            stop.set()
            thread.join()

    def stats(self):
        with self._lock:
            self._purge()
            return MappingProxyType(dict(self._counts, size=len(self._entries)))

    def set(self, key: str, value: Any, ttl: float | None = None) -> None:
        effective_ttl = self._default_ttl if ttl is None else ttl
        if effective_ttl <= 0:
            self.delete(key)
            return
        expires_at = self._clock() + effective_ttl
        with self._lock:
            if self._max_size is not None and len(self._entries) >= self._max_size:
                self._purge()
                if key not in self._entries and len(self._entries) >= self._max_size:
                    self._entries.popitem(last=False)
                    self._counts["evictions"] += 1
            self._entries[key] = (value, expires_at)
            self._entries.move_to_end(key)

    def touch(self, key: str, ttl: float) -> bool:
        """Reset a live entry's deadline without changing its value or LRU position."""
        if not math.isfinite(ttl) or ttl <= 0:
            raise ValueError("ttl must be finite and positive")
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return False
            value, expires_at = entry
            now = self._clock()
            if now >= expires_at:
                del self._entries[key]
                self._counts["expirations"] += 1
                return False
            self._entries[key] = (value, now + ttl)
            return True

    def get(self, key: str, default: Any = None) -> Any:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                self._counts["misses"] += 1
                return default
            value, expires_at = entry
            if self._clock() >= expires_at:
                del self._entries[key]
                self._counts["misses"] += 1
                self._counts["expirations"] += 1
                return default
            self._entries.move_to_end(key)
            self._counts["hits"] += 1
            return value

    def delete(self, key: str) -> None:
        with self._lock:
            if self._entries.pop(key, None) is not None:
                self._counts["invalidations"] += 1

    def invalidate_prefix(self, prefix: str) -> int:
        with self._lock:
            keys = [k for k in self._entries if isinstance(k, str) and k.startswith(prefix)]
            for key in keys:
                del self._entries[key]
            self._counts["invalidations"] += len(keys)
            return len(keys)

    def get_or_load(
        self,
        key: str,
        loader: Callable[[], Any],
        ttl: float | None = None,
        *,
        negative_ttl: float | None = None,
    ) -> Any:
        """Share a load on miss. Only a positive negative_ttl stores a loaded None."""
        sentinel = object()
        with self._lock:
            cached = self.get(key, default=sentinel)
            if cached is not sentinel:
                return cached
            pending = self._loading.get(key)
            if pending is None:
                future = Future()
                self._loading[key] = (threading.get_ident(), future)
            else:
                owner, future = pending
                if owner == threading.get_ident():
                    raise RuntimeError("Recursive load of the same cache key")

        # Neither waiting nor calling user code should block unrelated keys.
        if pending is not None:
            return future.result()

        try:
            value = loader()
            if value is not None:
                self.set(key, value, ttl=ttl)
            elif negative_ttl is not None and negative_ttl > 0:
                self.set(key, None, ttl=negative_ttl)
        except BaseException as exc:
            with self._lock:
                del self._loading[key]
                future.set_exception(exc)
            raise
        with self._lock:
            del self._loading[key]
            future.set_result(value)
        return value

    def _clear_function(self, scope):
        with self._lock:
            keys = [key for key in self._entries if isinstance(key, tuple) and key[0] == scope]
            for key in keys:
                del self._entries[key]
            self._counts["invalidations"] += len(keys)


def cached(cache, *, ttl=None, namespace=None):
    """Memoize pure functions using hashable arguments, scoped to each function."""

    def decorate(function):
        signature = inspect.signature(function)
        scope = (namespace, function)

        @wraps(function)
        def wrapper(*args, **kwargs):
            bound = signature.bind(*args, **kwargs)
            bound.apply_defaults()
            values = []
            for name, value in bound.arguments.items():
                if signature.parameters[name].kind == inspect.Parameter.VAR_KEYWORD:
                    value = tuple(sorted(value.items()))
                values.append(value)
            key = (scope, tuple(values))
            return cache.get_or_load(key, lambda: function(*args, **kwargs), ttl)

        wrapper.cache_clear = lambda: cache._clear_function(scope)
        return wrapper

    return decorate
