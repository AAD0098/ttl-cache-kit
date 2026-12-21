# ds-project-3

DS Project 3 - Public repository with tracked engineering issues.

## Caching Layer

`cache.py` provides a thread-safe `TTLCache` with per-entry expiration, prefix invalidation, and `get_or_load`.

Concurrent `get_or_load` misses for one key share the first caller's loader,
TTL and result. A failed load raises the same error for waiting callers and
can be retried. Different keys can load concurrently. Avoid circular loader
dependencies. A loader that requests its own missing key raises `RuntimeError`.

## Run Tests

```bash
python -m unittest -v
```
