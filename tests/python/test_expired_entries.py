"""An expired entry the background thread has not removed yet counts as absent
for every operation, as it already did for get() and ``in``."""
import multiprocessing as mp
import os
import shutil
import tempfile
import unittest

from pysciqlop_cache import Cache, FanoutCache

BIG = b"x" * 20000  # stored as a file, not a blob


def _add_racer(path, keys, barrier, results):
    cache = Cache(path)
    barrier.wait()
    results.put((os.getpid(), [cache.add(key, os.getpid()) for key in keys]))
    cache.close()


class _ExpiredEntries:
    def make_cache(self, path):
        raise NotImplementedError

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.cache = self.make_cache(self.dir)

    def tearDown(self):
        self.cache.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_add_replaces_an_expired_entry(self):
        for key, old in (("small", "old"), ("big", BIG)):
            self.cache.set(key, old, expire=0)
            self.assertTrue(self.cache.add(key, "new", tag="t"))
            self.assertEqual(self.cache.get(key, expire_time=True, tag=True), ("new", None, "t"))
            self.assertFalse(self.cache.add(key, "newer"))

    def test_add_then_get_never_sees_add_refused_and_get_missing(self):
        for i in range(200):
            self.cache.set(i, "old", expire=0)
            if not self.cache.add(i, "new"):
                self.assertIsNotNone(self.cache.get(i))

    def test_delete_of_an_expired_entry_reports_absent(self):
        self.cache.set("k", "v", expire=0)
        self.assertNotIn("k", self.cache)
        self.assertFalse(self.cache.delete("k"))
        with self.assertRaises(KeyError):
            del self.cache["k"]

    def test_incr_of_an_expired_entry_starts_from_default(self):
        self.cache.set("n", 41, expire=0)
        self.assertEqual(self.cache.incr("n", 1, default=10), 11)
        self.assertEqual(self.cache.get("n"), 11)


class CacheExpiredEntries(_ExpiredEntries, unittest.TestCase):
    def make_cache(self, path):
        return Cache(path)


class FanoutCacheExpiredEntries(_ExpiredEntries, unittest.TestCase):
    def make_cache(self, path):
        return FanoutCache(path, shards=4)


class CrossProcessAddOverExpired(unittest.TestCase):
    def test_exactly_one_process_wins(self):
        path = tempfile.mkdtemp()
        try:
            keys = [f"k{i}" for i in range(50)]
            cache = Cache(path)
            for key in keys:
                cache.set(key, "old", expire=0)
            ctx = mp.get_context("spawn")
            barrier, results = ctx.Barrier(4), ctx.Queue()
            procs = [ctx.Process(target=_add_racer, args=(path, keys, barrier, results))
                     for _ in range(4)]
            for p in procs:
                p.start()
            outcomes = [results.get(timeout=60) for _ in procs]
            for p in procs:
                p.join(timeout=60)
                self.assertEqual(p.exitcode, 0)
            for i, key in enumerate(keys):
                winners = [pid for pid, added in outcomes if added[i]]
                self.assertEqual(len(winners), 1, key)
                self.assertEqual(cache.get(key), winners[0])
            cache.close()
        finally:
            shutil.rmtree(path, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
