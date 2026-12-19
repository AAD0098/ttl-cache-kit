import unittest

from cache import TTLCache


class FakeClock:
    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class TestTTLCache(unittest.TestCase):
    def test_hit_and_expiry(self):
        clock = FakeClock()
        cache = TTLCache(default_ttl=10, clock=clock)
        cache.set("k1", "v1")
        self.assertEqual(cache.get("k1"), "v1")
        clock.advance(9.9)
        self.assertEqual(cache.get("k1"), "v1")
        clock.advance(0.2)
        self.assertIsNone(cache.get("k1"))

    def test_delete_and_prefix_invalidation(self):
        cache = TTLCache(default_ttl=60, clock=FakeClock())
        cache.set("user:1", "a")
        cache.set("user:2", "b")
        cache.set("item:1", "c")
        self.assertEqual(cache.invalidate_prefix("user:"), 2)
        self.assertIsNone(cache.get("user:1"))
        self.assertEqual(cache.get("item:1"), "c")
        cache.delete("item:1")
        self.assertIsNone(cache.get("item:1"))

    def test_get_or_load_caches_value(self):
        calls = 0

        def loader():
            nonlocal calls
            calls += 1
            return {"ok": True}

        cache = TTLCache(default_ttl=30, clock=FakeClock())
        first = cache.get_or_load("status", loader)
        second = cache.get_or_load("status", loader)
        self.assertEqual(first, {"ok": True})
        self.assertEqual(second, {"ok": True})
        self.assertEqual(calls, 1)


if __name__ == "__main__":
    unittest.main()
