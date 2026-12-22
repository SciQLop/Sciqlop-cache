"""Lifetimes, counters, keys and queue operations of the Python classes.
Each test reproduces a wrong result found in the 2026-12 review."""
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from collections import Counter
from datetime import timedelta
from pathlib import Path
from unittest import mock

from pysciqlop_cache import Cache, FanoutCache, FanoutIndex, Index, Lock, MsgspecSerializer


def _runtime_str(*parts):
    """A string that shares no object with an equal literal."""
    return "".join(parts)


class _Stores(unittest.TestCase):
    def store(self, cls=Cache, **kwargs):
        path = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, path, ignore_errors=True)
        store = cls(path, **kwargs)
        self.addCleanup(store.close)
        return store


class FractionalLifetimes(_Stores):
    def test_lifetime_under_a_second(self):
        for cls in (Cache, FanoutCache):
            cache = self.store(cls)
            stores = {
                "set": lambda: cache.set("set", 1, expire=0.6),
                "add": lambda: cache.add("add", 1, expire=0.6),
                "many": lambda: cache.set_many({"many": 1}, expire=0.6),
                "delta": lambda: cache.set("delta", 1, expire=timedelta(milliseconds=600)),
            }
            for key, store in stores.items():
                begin = time.monotonic()
                store()
                value = cache.get(key)
                if time.monotonic() - begin < 0.5:
                    self.assertEqual(value, 1, key)
            cache.set("touch", 1)
            cache.touch("touch", expire=0.6)
            time.sleep(0.8)
            for key in (*stores, "touch"):
                self.assertIsNone(cache.get(key), key)

    def test_lifetime_is_never_cut_short(self):
        cache = self.store()
        end = time.monotonic() + 2
        while time.monotonic() < end:
            begin = time.monotonic()
            cache.set("k", 1, expire=1)
            time.sleep(0.7)
            if time.monotonic() - begin < 0.95:
                self.assertEqual(cache.get("k"), 1)

    def test_zero_expires_at_once(self):
        cache = self.store()
        for _ in range(100):
            cache.set("k", 1, expire=0)
            self.assertIsNone(cache.get("k"))

    def test_lock_with_a_short_lifetime_excludes(self):
        cache = self.store()
        holder, other = Lock(cache, "l", expire=0.5), Lock(cache, "l", expire=0.5)
        holder.acquire()
        begin = time.monotonic()
        other.acquire()
        self.assertGreater(time.monotonic() - begin, 0.4)


class IncrKeepsTheEntrysMetadata(_Stores):
    def test_expire_and_tag_survive(self):
        for cls in (Cache, FanoutCache):
            cache = self.store(cls)
            cache.set("n", 1, expire=100, tag="t")
            before = cache.get("n", expire_time=True, tag=True)
            self.assertEqual(cache.incr("n", 4), 5)
            self.assertEqual(cache.decr("n"), 4)
            self.assertEqual(cache.get("n", expire_time=True, tag=True), (4, *before[1:]))

    def test_expired_counter_restarts_without_metadata(self):
        cache = self.store()
        cache.set("n", 7, expire=0, tag="t")
        self.assertEqual(cache.incr("n"), 1)
        self.assertEqual(cache.get("n", expire_time=True, tag=True), (1, None, None))


class Keys(_Stores):
    def test_str_key_starting_with_nul_is_its_own_key(self):
        for cls in (Cache, FanoutCache, Index, FanoutIndex):
            store = self.store(cls)
            expected = {"\x00i42": "str", 42: "int", "\x00": "nul", "\x00zz": 1, "": 2, "\x00s": 3}
            for key, value in expected.items():
                store[key] = value
            self.assertEqual({k: store[k] for k in store}, expected)
            self.assertEqual(store.get_many(expected), expected)
            self.assertIn("\x00", store)
            self.assertTrue(store.delete("\x00i42"))
            self.assertEqual(store[42], "int")

    def test_non_str_key_first_written_in_a_rolled_back_transaction(self):
        for cls in (Cache, Index, FanoutCache):
            store = self.store(cls)
            transact = (lambda: store.transact(5)) if cls is FanoutCache else store.transact
            with self.assertRaises(ZeroDivisionError):
                with transact():
                    store[5] = "a"
                    1 / 0
            store[5] = "b"
            self.assertEqual(list(store), [5])

    def test_non_str_keys_first_written_in_a_transaction(self):
        cache = self.store()
        with cache.transact():
            cache[1] = cache[2] = "a"
        cache[3] = "a"
        self.assertEqual(sorted(cache), [1, 2, 3])

    def test_equal_tuple_keys_are_one_key(self):
        cache = self.store()
        a, b = _runtime_str("ab", "cd"), _runtime_str("ab", "cd")
        inner = (a, 1)
        cache[(a, a)] = 1
        self.assertEqual(cache.get((a, b)), 1)
        cache[(inner, inner)] = 2
        self.assertEqual(cache.get(((a, 1), (b, 1))), 2)
        cache[(1, 1.0, True)] = 3
        self.assertIsNone(cache.get((1, 1, 1)))
        self.assertEqual({k: cache[k] for k in cache},
                         {(a, a): 1, (inner, inner): 2, (1, 1.0, True): 3})

    def test_equal_long_tuple_keys_are_one_key(self):
        cache = self.store()
        cache[tuple(str(i % 50) for i in range(100, 200))] = 1
        self.assertEqual(cache.get(tuple(str(i % 50) for i in range(100, 200))), 1)

    def test_key_encoding_is_recorded_once(self):
        # It was written again in every transaction, incr() included.
        cache = self.store()
        cache.incr(5)
        cache.incr(5)
        with mock.patch.object(Cache, "set_meta", side_effect=AssertionError):
            cache.incr(5)
        self.assertEqual(cache[5], 3)

    def test_too_deeply_nested_tuple_key_raises(self):
        key = ()
        for _ in range(1_000_000):
            key = (key, "a")
        with self.assertRaises(RecursionError):
            self.store().get(key)

    def test_tuple_keys_without_repeats_keep_their_stored_form(self):
        import base64
        import pickle
        cache = self.store()
        key = ("product", 1, 2.5, ("nested", b"bytes"), None)
        cache[key] = 1
        stored = "\x00p" + base64.b64encode(pickle.dumps(key, protocol=4)).decode()
        self.assertTrue(type(cache).__mro__[1].exists(cache, stored))

    def test_memoize_equal_arguments_are_one_call(self):
        cache = self.store()
        calls = []

        @cache.memoize()
        def f(x, y, **kwargs):
            calls.append(x)

        a, b = _runtime_str("ab", "cd"), _runtime_str("ab", "cd")
        f(a, a, z=a), f(a, b, z=a), f(b, a, z=b)
        self.assertEqual(len(calls), 1)

    def test_lock_on_a_non_str_key(self):
        cache = self.store()
        with cache.lock(5):
            self.assertIn(5, cache)
        self.assertNotIn(5, cache)

    def test_tag_with_nul(self):
        cache = self.store()
        cache.set("k", 1, tag="a\x00b")
        self.assertEqual(cache.get("k", tag=True), (1, "a\x00b"))


_POPPER = """
import sys
from pysciqlop_cache import FanoutIndex, Index
queue = {"Index": Index, "FanoutIndex": FanoutIndex}[sys.argv[2]](sys.argv[1])
input()
while True:
    try:
        print(queue.popitem()[1])
    except KeyError:
        assert len(queue) == 0, "KeyError on a non-empty queue"
        break
"""


class IndexAsAQueue(_Stores):
    def test_popitem_from_several_processes(self):
        for cls in (Index, FanoutIndex):
            queue = self.store(cls)
            queue.set_many({f"{i:05d}": i for i in range(600)})
            poppers = [subprocess.Popen([sys.executable, "-c", _POPPER, queue.path(), cls.__name__],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                                        cwd=tempfile.gettempdir())
                       for _ in range(3)]
            popped = Counter()
            for p in poppers:
                p.stdin.write("\n")
                p.stdin.flush()
            for p in poppers:
                popped.update(map(int, p.communicate()[0].split()))
                self.assertEqual(p.returncode, 0)
            self.assertEqual(popped, Counter(range(600)))

    def test_order_and_ends(self):
        for cls in (Index, FanoutIndex):
            index = self.store(cls)
            with self.assertRaises(KeyError):
                index.peekitem()
            with self.assertRaises(KeyError):
                index.popitem()
            index.set_many({f"k{i}": i for i in range(20)})
            index[(1, "a")] = "tuple"
            keys = index.keys()
            self.assertEqual(index.peekitem()[0], keys[-1])
            self.assertEqual(index.peekitem(last=False)[0], keys[0])
            self.assertEqual([index.popitem(last=False)[0] for _ in keys], keys)

    def test_setdefault_never_replaces_a_value_stored_meanwhile(self):
        index = self.store(Index)
        missing_once = index.get

        def get(key, default=None, **kwargs):
            index.get = missing_once
            value = missing_once(key, default, **kwargs)
            index.set(key, "other")  # another process, between the read and the write
            return value

        index.get = get
        self.assertEqual(index.setdefault("k", "mine"), "other")
        self.assertEqual(index["k"], "other")


class UnreadableValueFile(_Stores):
    def test_queue_operations_raise(self):
        # They retried forever: the row stays while its file exists.
        for cls in (Index, FanoutIndex):
            index = self.store(cls)
            index["a"] = b"x" * 20_000
            for file in Path(index.path()).rglob("*"):
                if file.is_file() and not file.name.startswith("sciqlop-cache.db"):
                    file.chmod(0)
                    self.addCleanup(file.chmod, 0o600)
                    if os.access(file, os.R_OK):
                        self.skipTest("the permissions don't stop this user")
            for operation in (index.peekitem, index.popitem, lambda: index.setdefault("a", 1)):
                with self.assertRaises(KeyError):
                    operation()
            self.assertEqual(len(index), 1)


class GetWithMetadata(_Stores):
    def test_value_and_metadata_come_from_one_read(self):
        for cls in (Cache, FanoutCache):
            cache = self.store(cls)
            cache.set("k", 1, expire=100, tag="old")
            # The second read of a two-step get() would see this change.
            cache.expire_and_tag = lambda key: self.fail("metadata read separately")
            for read in (cache.get, cache.pop):
                value, expire, tag = read("k", expire_time=True, tag=True)
                self.assertEqual((value, tag), (1, "old"))
                self.assertAlmostEqual(expire, time.time() + 100, delta=2)
            self.assertEqual(cache.get("k", "none", expire_time=True, tag=True), ("none", None, None))


class Timeouts(_Stores):
    def test_very_long_timeouts_still_wait(self):
        holder_code = ("import sys, time; from pysciqlop_cache import Cache; c = Cache(sys.argv[1])\n"
                       "with c.transact(): print('in', flush=True); time.sleep(0.5)")
        for timeout in (float("inf"), 1e10):
            cache = self.store(timeout=timeout)
            holder = subprocess.Popen([sys.executable, "-c", holder_code, cache.path()],
                                      stdout=subprocess.PIPE, cwd=tempfile.gettempdir())
            self.assertEqual(holder.stdout.readline().strip(), b"in")
            cache.set("k", 1)
            holder.communicate()


class MsgspecArrays(unittest.TestCase):
    def setUp(self):
        try:
            import msgspec  # noqa: F401
            import numpy
        except ImportError:
            self.skipTest("needs numpy and msgspec")
        self.np = numpy
        self.serializer = MsgspecSerializer()

    def test_structured_arrays_round_trip(self):
        np = self.np
        for dtype in ([("a", "<i4"), ("b", "<f8", (2,))], np.dtype([("a", "i1"), ("b", "f8")], align=True)):
            array = np.zeros(3, dtype)
            array["a"] = [1, 2, 3]
            loaded = self.serializer.loads(self.serializer.dumps(array))
            self.assertEqual(loaded.dtype, array.dtype)
            np.testing.assert_array_equal(loaded, array)

    def test_arrays_of_objects_are_refused_when_stored(self):
        np = self.np
        for array in (np.array([{}, None], dtype=object), np.zeros(2, [("a", object)]),
                      np.array(["a", "b"], dtype=np.dtypes.StringDType())):
            with self.assertRaises(TypeError):
                self.serializer.dumps(array)


if __name__ == "__main__":
    unittest.main()
