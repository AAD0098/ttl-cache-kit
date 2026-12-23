import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import Mock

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

    def test_missing_record_is_retried_without_positive_negative_ttl(self):
        for options in ({}, {"negative_ttl": None}, {"negative_ttl": 0}, {"negative_ttl": -1}):
            with self.subTest(options=options):
                cache = TTLCache(clock=FakeClock())
                loader = Mock(side_effect=[None, "created"])
                self.assertIsNone(cache.get_or_load("key", loader, **options))
                self.assertEqual(cache.stats()["size"], 0)
                self.assertEqual(cache.get_or_load("key", loader, **options), "created")

    def test_negative_entry_expires_independently_of_normal_ttl(self):
        clock = FakeClock()
        cache = TTLCache(clock=clock)
        loader = Mock(side_effect=[None, 0, "updated"])

        def read():
            return cache.get_or_load("key", loader, ttl=10, negative_ttl=2)

        self.assertIsNone(read())
        clock.advance(1)
        self.assertIsNone(cache.get("key", "missing"))
        self.assertIsNone(read())
        loader.assert_called_once_with()
        clock.advance(1)
        self.assertEqual(read(), 0)
        clock.advance(9)
        self.assertEqual(read(), 0)
        clock.advance(1)
        self.assertEqual(read(), "updated")
        self.assertEqual(cache.stats()["expirations"], 2)

    def test_negative_ttl_does_not_cache_loader_errors(self):
        cache = TTLCache(clock=FakeClock())
        loader = Mock(side_effect=[ValueError("offline"), "ok"])
        with self.assertRaisesRegex(ValueError, "offline"):
            cache.get_or_load("key", loader, negative_ttl=5)
        self.assertEqual(cache.get_or_load("key", loader, negative_ttl=5), "ok")

    def test_concurrent_misses_share_result_or_failure(self):
        for failure, negative_ttl in ((False, None), (False, 30), (True, 30)):
            with self.subTest(failure=failure, negative_ttl=negative_ttl):
                started = Event()
                second_lookup = Event()

                class ObservedCache(TTLCache):
                    def get(self, key, default=None):
                        value = super().get(key, default)
                        if started.is_set():
                            second_lookup.set()
                        return value

                cache = ObservedCache()

                def load():
                    started.set()
                    self.assertTrue(second_lookup.wait(3))
                    if failure:
                        raise ValueError("unavailable")
                    return None

                loader = Mock(side_effect=load)
                with ThreadPoolExecutor(max_workers=2) as pool:
                    first = pool.submit(cache.get_or_load, "key", loader, negative_ttl=negative_ttl)
                    self.assertTrue(started.wait(3))
                    second = pool.submit(cache.get_or_load, "key", loader)
                    for task in (first, second):
                        if failure:
                            with self.assertRaisesRegex(ValueError, "unavailable"):
                                task.result(timeout=3)
                        else:
                            self.assertIsNone(task.result(timeout=3))
                loader.assert_called_once_with()
                expected = "retry" if failure or negative_ttl is None else None
                self.assertEqual(cache.get_or_load("key", lambda: "retry"), expected)

    def test_other_keys_can_load_while_one_loader_waits(self):
        cache = TTLCache()
        started, release = Event(), Event()

        def load():
            started.set()
            self.assertTrue(release.wait(3))
            return "first"

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(cache.get_or_load, "a", load)
            try:
                self.assertTrue(started.wait(3))
                second = pool.submit(cache.get_or_load, "b", lambda: "second")
                self.assertEqual(second.result(timeout=3), "second")
            finally:
                release.set()
            self.assertEqual(first.result(timeout=3), "first")

    def test_recursive_load_fails_without_poisoning_key(self):
        cache = TTLCache()
        with self.assertRaisesRegex(RuntimeError, "Recursive load"):
            cache.get_or_load("a", lambda: cache.get_or_load("a", lambda: 1))
        self.assertEqual(cache.get_or_load("a", lambda: 2), 2)


if __name__ == "__main__":
    unittest.main()
