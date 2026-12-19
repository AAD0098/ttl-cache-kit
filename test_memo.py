import unittest
from cache import TTLCache, cached


class MemoTests(unittest.TestCase):
    def test_purge(self):
        now = 0
        c = TTLCache(clock=lambda: now)
        c.set("old", 1, ttl=1)
        c.set("new", 2, ttl=3)
        now = 1
        self.assertEqual(c.purge_expired(), 1)
        self.assertEqual(c.purge_expired(), 0)
        self.assertEqual(c.stats()["expirations"], 1)
        self.assertEqual(c.get("new"), 2)

    def test_namespaces_and_expiry(self):
        now = 0
        c = TTLCache(clock=lambda: now)
        calls = []

        @cached(c, ttl=2, namespace="first")
        def first(x, y=1):
            calls.append(x)
            return x + y

        @cached(c, namespace="second")
        def second(x, y=1):
            return x - y

        self.assertEqual(first(4), 5)
        self.assertEqual(first(y=1, x=4), 5)
        self.assertEqual(second(4), 3)
        self.assertEqual(c.stats()["hits"], 1)
        self.assertEqual(c.stats()["misses"], 2)
        first.cache_clear()
        self.assertEqual(c.stats()["size"], 1)
        first(4)
        now = 2
        first(4)
        self.assertEqual(len(calls), 3)
        self.assertEqual(second(4), 3)
        c.invalidate_prefix("ordinary")

    def test_background_purge(self):
        from threading import Event

        done = Event()
        now = 0

        class TestCache(TTLCache):
            def purge_expired(self):
                count = super().purge_expired()
                if count:
                    done.set()
                return count

        cache = TestCache(clock=lambda: now)
        cache.set("old", 1, ttl=1)
        now = 1
        with cache.background_purge(0.01):
            self.assertTrue(done.wait(2))
        self.assertEqual(cache.stats()["expirations"], 1)
