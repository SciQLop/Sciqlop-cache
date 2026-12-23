"""Values must survive maintenance (check, clear), rollbacks, other processes
and fork(). Each test reproduces a loss, a hang or a leak found in the 2026-12
review."""
import contextlib
import os
import pickle
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

import pysciqlop_cache
from pysciqlop_cache import Cache, FanoutCache, FanoutIndex, Index, Timeout

FILE_VALUE = b"x" * 20_000  # stored as a file, not a blob
BIG_FILE_VALUE = b"x" * 3_000_000  # written before the store is locked


def _python(code, *args, **kwargs):
    # Not from the repository root: its pysciqlop_cache/ has no compiled module.
    env = dict(os.environ, PYTHONWARNINGS="ignore")
    return subprocess.Popen([sys.executable, "-c", code, *map(str, args)],
                            stdout=subprocess.PIPE, text=True, env=env,
                            cwd=tempfile.gettempdir(), **kwargs)


_WRITER = """
import sys, time
from pysciqlop_cache import Cache
cache, size = Cache(sys.argv[1]), int(sys.argv[2])
end, i = time.time() + float(sys.argv[3]), 0
print("ready", flush=True)
while time.time() < end:
    cache.set(f"k{i}", b"x" * size)
    i += 1
    time.sleep(0.001)
print(i)
"""

_LOCK_HOLDER = """
import sys, time
from pysciqlop_cache import Cache
cache = Cache(sys.argv[1])
with cache.transact():
    print("ready", flush=True)
    time.sleep(float(sys.argv[2]))
"""


class _TempStore(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def open(self, cls=Cache, **kwargs):
        store = cls(self.dir, **kwargs)
        self.addCleanup(store.close)
        return store

    def start(self, code, *args):
        process = _python(code, self.dir, *args)
        self.addCleanup(process.stdout.close)
        self.addCleanup(process.wait)
        self.assertEqual(process.stdout.readline().strip(), "ready")
        return process

    def value_files(self, folder=None):
        return [p for p in Path(folder or self.dir).rglob("*")
                if p.is_file() and not p.name.startswith("sciqlop-cache.db")]


class CheckFixSparesLiveValues(_TempStore):
    def _check_while_writing(self, size):
        cache = self.open()
        writer = self.start(_WRITER, size, 2.5)
        reported = 0
        while writer.poll() is None:
            reported += cache.check(fix=True).orphaned_files
        stored = int(writer.stdout.read())
        lost = [i for i in range(stored) if cache.get(f"k{i}") is None]
        self.assertGreater(stored, 10)
        self.assertEqual(lost, [])
        self.assertEqual(reported, 0, "a file being stored is not an orphan")

    def test_files_stored_by_another_process_meanwhile(self):
        self._check_while_writing(len(FILE_VALUE))

    def test_big_files_stored_by_another_process_meanwhile(self):
        self._check_while_writing(len(BIG_FILE_VALUE))


class ClearLosesNothingElse(_TempStore):
    def test_rolled_back_clear_keeps_the_values(self):
        cache = self.open()
        cache.set("file", FILE_VALUE)
        cache.set("blob", 1)
        with self.assertRaises(ZeroDivisionError):
            with cache.transact():
                cache.clear()
                self.assertEqual(len(cache), 0)
                1 / 0
        self.assertEqual(cache.get("file"), FILE_VALUE)
        self.assertEqual(cache.get("blob"), 1)
        self.assertTrue(cache.check().ok)

    def test_clear_on_a_locked_store_raises_and_keeps_the_values(self):
        cache = self.open(timeout=0.1)
        cache.set("file", FILE_VALUE)
        holder = self.start(_LOCK_HOLDER, 1)
        with self.assertRaises(Timeout):
            cache.clear()
        holder.wait()
        self.assertEqual(cache.get("file"), FILE_VALUE)

    def test_values_stored_by_another_process_meanwhile(self):
        cache = self.open()
        writer = self.start(_WRITER, len(FILE_VALUE), 2.5)
        while writer.poll() is None:
            cache.clear()
            time.sleep(0.02)
        self.assertEqual(cache.check().dangling_rows, 0)

    def test_clear_reclaims_the_disk_at_once(self):
        cache = self.open()
        for i in range(20):
            cache.set(i, FILE_VALUE)
        (Path(self.dir) / "ab").mkdir(exist_ok=True)
        (Path(self.dir) / "ab" / "stray").write_bytes(b"orphan")
        cache.clear()
        self.assertEqual((len(cache), cache.size(), self.value_files()), (0, 0, []))
        self.assertTrue(cache.check().ok)


class RolledBackWritesLeaveNoFile(_TempStore):
    def test_no_file_left(self):
        cache = self.open()
        cache.set("kept", FILE_VALUE)
        with self.assertRaises(ZeroDivisionError):
            with cache.transact():
                cache.set("set", FILE_VALUE)
                cache.set("set", FILE_VALUE)
                cache.add("added", FILE_VALUE)
                cache.set("big", BIG_FILE_VALUE)
                cache.set_many({"many": FILE_VALUE})
                cache.set("kept", FILE_VALUE + b"y")
                1 / 0
        self.assertEqual(len(self.value_files()), 1)
        self.assertEqual(cache.get("kept"), FILE_VALUE)

    def test_committed_files_stay(self):
        cache = self.open()
        with cache.transact():
            cache.set("a", FILE_VALUE)
            with cache.transact():
                cache.set("b", BIG_FILE_VALUE)
        self.assertEqual((cache.get("a"), cache.get("b")), (FILE_VALUE, BIG_FILE_VALUE))

    def test_timed_out_big_write_leaves_no_file(self):
        cache = self.open(timeout=0.1)
        holder = self.start(_LOCK_HOLDER, 1)
        with self.assertRaises(Timeout):
            cache.set("big", BIG_FILE_VALUE)
        holder.wait()
        self.assertEqual(self.value_files(), [])


class RecencyIsSharedByProcesses(_TempStore):
    def test_value_read_after_another_process_wrote_many_is_kept(self):
        cache = self.open(max_size=100_000_000)
        cache.set("hot", b"h" * 1000)
        writer = _python("import sys; from pysciqlop_cache import Cache; c = Cache(sys.argv[1])\n"
                         "for i in range(500): c.set(f'cold{i}', b'c' * 1000)", self.dir)
        writer.communicate()
        self.assertEqual(writer.returncode, 0)
        self.assertEqual(cache.get("hot"), b"h" * 1000)
        cache.set_max_cache_size(100_000)
        cache.evict()
        self.assertLess(len(cache), 150)
        self.assertIn("hot", cache)


class OpeningAnUpToDateStoreOnlyReads(_TempStore):
    def test_open_while_another_process_writes(self):
        for kwargs in ({}, {"max_size": 1000, "max_blob_size": 100}):
            self.open(**kwargs).close()
            holder = self.start(_LOCK_HOLDER, 3)
            begin = time.monotonic()
            store = Cache(self.dir, timeout=0.1, **kwargs)
            self.assertLess(time.monotonic() - begin, 2)
            self.assertEqual(len(store), 0)
            store.close()
            holder.wait()


# Leaves the database as an older version would, and keeps it locked.
_OUTDATED_AND_LOCKED = """
import sqlite3, sys, time
from pathlib import Path
db = sqlite3.connect(sorted(Path(sys.argv[1]).rglob("sciqlop-cache.db"))[0], isolation_level=None)
db.execute("DELETE FROM meta WHERE key = ?", sys.argv[3:] or ["schema_v"])
db.execute("BEGIN EXCLUSIVE")
print("ready", flush=True)
time.sleep(float(sys.argv[2]))
db.execute("COMMIT")
"""


class OpeningAnOlderFanoutStoreOnlyReads(_TempStore):
    def test_without_a_recorded_size(self):
        self.open(FanoutCache, shard_count=1).close()
        self.start(_OUTDATED_AND_LOCKED, 2, "max_size")
        FanoutCache(self.dir, timeout=0.1).close()


_OUTDATED_AND_LOCKED_UNTIL_TOLD = _OUTDATED_AND_LOCKED.replace(
    "time.sleep(float(sys.argv[2]))", "sys.stdin.readline()")


class OpeningWaitsForALock(_TempStore):
    def test_other_threads_run_meanwhile(self):
        for cls in (Cache, Index, FanoutCache, FanoutIndex):
            path = self.dir + "/" + cls.__name__
            cls(path).close()
            with _python(_OUTDATED_AND_LOCKED_UNTIL_TOLD, path, stdin=subprocess.PIPE) as holder:
                self.assertEqual(holder.stdout.readline().strip(), "ready")
                def release_after_a_while():
                    for _ in range(20):
                        time.sleep(0.01)
                    print(file=holder.stdin, flush=True)
                thread = threading.Thread(target=release_after_a_while)
                thread.start()
                self.addCleanup(thread.join)
                # Times out if this thread keeps the other one from releasing the lock.
                cls(path, timeout=10).close()

    def test_timeout_is_not_multiplied(self):
        self.open().close()
        self.start(_OUTDATED_AND_LOCKED, 7)
        begin = time.monotonic()
        with self.assertRaises(Timeout):
            Cache(self.dir, timeout=2)
        self.assertLess(time.monotonic() - begin, 5)


_OPEN_AT = """
import sys, time
from pysciqlop_cache import Cache
print("ready", flush=True)
sys.stdin.readline()
assert Cache(sys.argv[1], timeout=20).get("old") == 1
"""


class VeryOldStore(_TempStore):
    def make_old(self):
        with contextlib.closing(Cache(self.dir)) as cache:
            cache.set("old", 1)
        with contextlib.closing(sqlite3.connect(self.dir + "/sciqlop-cache.db")) as db:
            db.executescript("""
                DELETE FROM meta WHERE key = 'schema_v';
                DROP INDEX idx_cache_tag;
                ALTER TABLE cache DROP COLUMN tag;""")

    def test_store_without_tags_is_upgraded(self):
        self.make_old()
        cache = self.open()
        self.assertEqual(cache.get("old"), 1)
        cache.set("new", 1, tag="t")
        self.assertEqual(cache.evict_tag("t"), 1)

    def test_several_processes_upgrade_it_at_once(self):
        self.make_old()
        openers = [_python(_OPEN_AT, self.dir, stdin=subprocess.PIPE) for _ in range(6)]
        for opener in openers:
            self.addCleanup(opener.stdout.close)
            self.addCleanup(opener.wait)
            opener.stdout.readline()
        for opener in openers:
            opener.stdin.close()
        self.assertEqual([opener.wait() for opener in openers], [0] * 6)


# Goes on using a store that gets damaged: works again at the end.
_KEEPS_READING = """
import sys, time
from pysciqlop_cache import Cache
cache = Cache(sys.argv[1])
print("ready", flush=True)
end = time.time() + 4
while time.time() < end:
    try:
        for i in range(0, 2000, 7):
            cache.get(f"k{i}")
        cache.set("other", 1)
    except RuntimeError as error:
        last, at = error, time.time()
    time.sleep(0.01)
cache.set("other", 2)
assert cache.get("other") == 2
assert "at" not in globals() or time.time() - at > 1, last
"""


class CorruptedDatabase(_TempStore):
    def damaged(self, cls, damage):
        path = tempfile.mkdtemp(dir=self.dir)
        with contextlib.closing(cls(path)) as store:
            store.set_many({f"k{i}": b"v" * 500 for i in range(2000)})
        damage(sorted(Path(path).rglob("sciqlop-cache.db"))[0])
        return path

    @staticmethod
    def garbage(db):
        # In place: shortening a file another process maps would kill that process.
        with open(db, "r+b") as f:
            f.write(b"\xff" * db.stat().st_size)

    @staticmethod
    def cut(db):
        os.truncate(db, db.stat().st_size // 2)

    @staticmethod
    def scribble(db):
        with open(db, "r+b") as f:
            for offset in range(16 * 4096, db.stat().st_size, 4096):
                f.seek(offset)
                f.write(b"\xff" * 200)

    def test_opening_an_index_raises_a_dedicated_error(self):
        for cls in (Index, FanoutIndex):
            for damage in (self.garbage, self.cut):
                with self.subTest(cls=cls.__name__, damage=damage.__name__):
                    with self.assertRaises(pysciqlop_cache.CorruptedError):
                        cls(self.damaged(cls, damage))
        self.assertTrue(issubclass(pysciqlop_cache.CorruptedError, RuntimeError))

    def test_reading_a_damaged_page_of_an_index_raises_it_too(self):
        index = Index(self.damaged(Index, self.scribble))
        self.addCleanup(index.close)
        for _ in range(2):
            with self.assertRaises(pysciqlop_cache.CorruptedError):
                for i in range(2000):
                    index.get(f"k{i}")

    def check_works(self, cache):
        cache.set("new", 1)
        cache.set("big", BIG_FILE_VALUE)
        self.assertEqual(cache.get("new"), 1)
        self.assertEqual(cache.get("big"), BIG_FILE_VALUE)
        self.assertTrue(cache.check().ok)

    def test_opening_a_cache_starts_it_again(self):
        for cls in (Cache, FanoutCache):
            for damage in (self.garbage, self.cut):
                with self.subTest(cls=cls.__name__, damage=damage.__name__):
                    path = self.damaged(cls, damage)
                    with contextlib.closing(cls(path)) as cache:
                        self.check_works(cache)
                    with contextlib.closing(cls(path)) as cache:
                        self.assertEqual(cache.get("new"), 1)

    def test_old_value_files_are_removed(self):
        with contextlib.closing(self.open()) as cache:
            cache.set("big", BIG_FILE_VALUE)
        file, = self.value_files()
        os.utime(file, (time.time() - 3600,) * 2)  # young ones may be a write in progress
        self.garbage(Path(self.dir) / "sciqlop-cache.db")
        self.open()
        self.assertEqual(self.value_files(), [])

    def test_a_fanout_cache_keeps_its_shards_and_healthy_entries(self):
        path = tempfile.mkdtemp(dir=self.dir)
        with contextlib.closing(FanoutCache(path, shard_count=3)) as cache:
            for i in range(300):
                cache.set(f"k{i}", i)
        self.garbage(sorted(Path(path).rglob("sciqlop-cache.db"))[0])
        with contextlib.closing(FanoutCache(path)) as cache:
            left = [i for i in range(300) if cache.get(f"k{i}") == i]
        self.assertEqual(len(list(Path(path).iterdir())), 3)
        self.assertGreater(len(left), 150)

    def test_an_open_cache_starts_again_after_one_error(self):
        path = self.damaged(Cache, lambda db: None)
        cache = Cache(path, max_size=50_000_000)
        self.addCleanup(cache.close)
        cache.set(("a", "tuple"), 1)
        cache.close()
        cache = Cache(path)
        self.addCleanup(cache.close)
        other = _python(_KEEPS_READING, path)
        self.addCleanup(other.stdout.close)
        self.addCleanup(other.wait)
        self.assertEqual(other.stdout.readline().strip(), "ready")
        self.scribble(Path(path) / "sciqlop-cache.db")
        errors = 0
        for i in range(2000):
            try:
                cache.get(f"k{i}")
            except pysciqlop_cache.CorruptedError:
                errors += 1
        self.assertLessEqual(errors, 1)  # none if the other process was first
        self.assertIsNone(cache.get("k0"))
        self.check_works(cache)
        cache.set(("another", "tuple"), 2)
        cache.close()
        reopened = Cache(path)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.get_meta(pysciqlop_cache._META_MAX_SIZE), "50000000")
        self.assertIn(("another", "tuple"), list(reopened))
        self.assertEqual(other.wait(20), 0)

    def damaged_while_open(self, **kwargs):
        """An open cache that just raised, with bytes of the damage."""
        path = self.damaged(Cache, lambda db: None)
        cache = Cache(path, **kwargs)
        self.addCleanup(cache.close)
        self.scribble(Path(path) / "sciqlop-cache.db")
        with self.assertRaises(pysciqlop_cache.CorruptedError):
            for i in range(2000):
                cache.get(f"k{i}")
        return path, cache

    def test_a_repair_that_had_to_give_up_is_tried_again(self):
        path, cache = self.damaged_while_open(timeout=0.2)
        blocker = _python("import sqlite3, sys; db = sqlite3.connect(sys.argv[1], isolation_level=None);"
                          "db.execute('BEGIN IMMEDIATE'); print('ready', flush=True); sys.stdin.readline()",
                          path + "/sciqlop-cache.db", stdin=subprocess.PIPE)
        with blocker:
            self.assertEqual(blocker.stdout.readline().strip(), "ready")
            with self.assertRaises(pysciqlop_cache.Timeout):
                cache.get("k0")
            blocker.stdin.close()
        self.check_works(cache)

    def test_closing_a_damaged_cache_does_not_empty_it(self):
        path, cache = self.damaged_while_open()
        cache.close()
        self.assertIn(b"\xff" * 200, (Path(path) / "sciqlop-cache.db").read_bytes())

    def test_only_its_own_value_files_are_removed(self):
        path = Path(self.damaged(Cache, lambda db: None))
        with contextlib.closing(Cache(str(path / "nested"))) as nested:
            nested.set("k", b"x" * 50_000)
        mine = [path / "notes.txt", path / "sub" / "data.csv", path / "ab" / "cd" / "mine.txt"]
        for file in mine:
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text("mine")
        an_hour_ago = time.time() - 3600
        for file in path.rglob("*"):
            os.utime(file, (an_hour_ago, an_hour_ago))
        self.garbage(path / "sciqlop-cache.db")
        with contextlib.closing(Cache(str(path))) as cache:
            self.assertEqual(len(cache), 0)  # it did start again
        self.assertEqual([file for file in mine if not file.exists()], [])
        with contextlib.closing(Cache(str(path / "nested"))) as nested:
            self.assertEqual(nested.get("k"), b"x" * 50_000)

    def test_a_process_that_died_while_repairing(self):
        cache = self.open()
        cache.set("k", 1)
        # Not this process: its sqlite3 module would drop the store's file locks.
        subprocess.run([sys.executable, "-c", "import sqlite3, sys; db = sqlite3.connect(sys.argv[1]);"
                        "[db.execute(f'DROP TABLE {t}') for t in ('cache', 'meta', 'trash')]; db.commit()",
                        self.dir + "/sciqlop-cache.db"], check=True)
        with self.assertRaises(RuntimeError):
            cache.set("k", 2)
        self.check_works(cache)

    def test_a_file_without_header_is_only_replaced_once_nobody_uses_it(self):
        path = self.damaged(Cache, lambda db: None)
        user = _python("import sys; from pysciqlop_cache import Cache; c = Cache(sys.argv[1]);"
                       "print('ready', flush=True); sys.stdin.readline()", path, stdin=subprocess.PIPE)
        with user:
            self.assertEqual(user.stdout.readline().strip(), "ready")
            self.garbage(Path(path) / "sciqlop-cache.db")
            with self.assertRaises(pysciqlop_cache.CorruptedError):
                Cache(path, timeout=1)
            user.stdin.close()
        with contextlib.closing(Cache(path)) as cache:
            self.check_works(cache)

    def test_other_failures_are_not_corruption(self):
        def folder(db): db.unlink(); db.mkdir()
        with self.assertRaises(RuntimeError) as caught:
            Cache(self.damaged(Cache, folder))
        self.assertNotIsInstance(caught.exception, pysciqlop_cache.CorruptedError)


class CloseDoesNotWaitForEviction(_TempStore):
    def test_close_while_another_process_blocks_the_eviction(self):
        cache = self.open(max_size=10_000_000)
        cache.set_many({f"k{i}": b"c" * 1000 for i in range(500)})
        self.start(_LOCK_HOLDER, 6)
        cache.set_max_cache_size(10_000)
        time.sleep(1.5)  # the background thread has started evicting
        start = time.monotonic()
        cache.close()
        self.assertLess(time.monotonic() - start, 2.5)


class FilesAreWrittenBeforeLocking(_TempStore):
    """A slow disk must only slow down the operation that writes to it."""

    OPERATIONS = {
        "set": lambda cache: cache.set("k", FILE_VALUE),
        "add": lambda cache: cache.add("k", FILE_VALUE),
        "set_many": lambda cache: cache.set_many({"small": 1, "k": FILE_VALUE}),
    }

    def start_blocked(self, operation):
        """The operation in a thread, waiting for another process's lock with its file written."""
        cache = Cache(tempfile.mkdtemp(dir=self.dir))
        self.addCleanup(cache.close)
        holder = _python(_LOCK_HOLDER, cache.path(), 1.5)
        self.addCleanup(holder.stdout.close)
        self.addCleanup(holder.wait)
        self.assertEqual(holder.stdout.readline().strip(), "ready")
        thread = threading.Thread(target=self.OPERATIONS[operation], args=(cache,))
        thread.start()
        self.addCleanup(thread.join)
        time.sleep(0.5)
        return cache, thread, holder

    def test_file_is_there_before_the_lock_is_free(self):
        for operation in self.OPERATIONS:
            with self.subTest(operation):
                cache, thread, holder = self.start_blocked(operation)
                files = self.value_files(cache.path())
                self.assertIsNone(holder.poll(), "too slow to tell")
                self.assertEqual(len(files), 1)
                thread.join()
                self.assertEqual(cache.get("k"), FILE_VALUE)
                cache.clear()

    def test_file_deleted_meanwhile_is_written_again(self):
        # check(fix=True) of another process does it to a file older than a minute.
        for operation in self.OPERATIONS:
            with self.subTest(operation):
                cache, thread, _ = self.start_blocked(operation)
                for file in self.value_files(cache.path()):
                    file.unlink()
                thread.join()
                self.assertEqual(cache.get("k"), FILE_VALUE)
                self.assertTrue(cache.check().ok)

    def test_maintenance_while_other_processes_store_files(self):
        cache = self.open()
        writers = [self.start(_WRITER, size, 3) for size in (9_000, 20_000, 200_000)]
        while any(writer.poll() is None for writer in writers):
            cache.check(fix=True)
            cache.clear()
            time.sleep(0.02)
        cache.set_many({f"k{i}": FILE_VALUE for i in range(20)})
        result = cache.check()
        self.assertEqual(result.dangling_rows, 0)
        self.assertTrue(result.counters_consistent)
        self.assertTrue(all(cache.get(key) is not None for key in cache))

    def gets_during_a_big_set(self, cache, data):
        go = threading.Event()
        def write():
            go.wait()
            # The C++ method: Cache.set() pickles first, holding the GIL.
            super(Cache, cache).set("big", data)
        writer = threading.Thread(target=write)
        writer.start()
        go.set()
        gets = 0
        while writer.is_alive():
            cache.get("small")
            gets += 1
            time.sleep(0.0005)
        writer.join()
        return gets

    def test_get_during_a_big_set(self):
        cache = self.open()
        cache.set("small", 1)
        data = pickle.dumps(b"x" * 100_000_000)
        # Either thread can stall on a busy machine, so one good try is enough:
        # if get() waited for the write, only one or two would ever get through.
        self.assertTrue(any(self.gets_during_a_big_set(cache, data) > 10 for _ in range(5)))
        self.assertEqual(len(cache.get("big")), 100_000_000)


_BUSY_WRITER = """
import sys, time
from pysciqlop_cache import Cache
cache, end = Cache(sys.argv[1]), time.time() + float(sys.argv[2])
print("ready", flush=True)
while time.time() < end:
    cache.set("k", b"x" * 5000)
"""


# Each thread is in a transaction on its store and uses the other's.
_CROSSED_TRANSACTIONS = """
import sys, threading
from pysciqlop_cache import Cache, FanoutCache, Timeout
if sys.argv[2] == "FanoutCache":
    cache = FanoutCache(sys.argv[1], timeout=1.5, shard_count=2)
    keys = [f"k{i}" for i in range(100)]
    with cache.transact("k0"):
        found = []
        def probe(key):
            try: cache.set(key, 0); found.append(None)
            except Timeout: found.append(key)
        # a key of the other shard: the one that doesn't wait
        for key in keys[1:]:
            found.clear()
            t = threading.Thread(target=probe, args=(key,)); t.start(); t.join()
            if found[0] is None: other = key; break
    stores = [(cache, "k0"), (cache, other)]
    enter = lambda i: cache.transact(stores[i][1])
else:
    stores = [(Cache(sys.argv[1] + f"/{i}", timeout=1.5), "k") for i in range(2)]
    enter = lambda i: stores[i][0].transact()
barrier, results = threading.Barrier(2), []
def work(i):
    try:
        with enter(i):
            barrier.wait()
            store, key = stores[1 - i]
            store.set(key, i)
        results.append("done")
    except Timeout:
        results.append("timeout")
threads = [threading.Thread(target=work, args=(i,)) for i in range(2)]
for t in threads: t.start()
for t in threads: t.join()
assert "timeout" in results, results
for store, key in stores:
    store.set(key, "after")
    assert store.get(key) == "after"
"""


class CrossedTransactions(_TempStore):
    def test_one_thread_times_out(self):
        for cls in ("Cache", "FanoutCache"):
            with self.subTest(cls=cls):
                process = _python(_CROSSED_TRANSACTIONS, tempfile.mkdtemp(dir=self.dir), cls)
                self.addCleanup(process.stdout.close)
                try:
                    self.assertEqual(process.wait(20), 0)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    self.fail("the two threads wait for each other forever")


class WritersTakeTurns(_TempStore):
    def test_busy_process_does_not_starve_another(self):
        # SQLite's own wait sleeps up to 0.1 s between two tries. The lock is not a
        # queue: one wait can still be long, so count the writes that got through.
        cache = self.open()
        writer = self.start(_BUSY_WRITER, 4)
        writes = 0
        while writer.poll() is None:
            cache.set("mine", 1)
            writes += 1
            time.sleep(0.005)
        self.assertGreater(writes, 10)

    def test_timeout_is_respected(self):
        cache = self.open(timeout=0.5)
        self.start(_LOCK_HOLDER, 3)
        begin = time.monotonic()
        with self.assertRaises(Timeout):
            cache.set("k", 1)
        self.assertGreater(time.monotonic() - begin, 0.45)
        self.assertLess(time.monotonic() - begin, 2)


@unittest.skipUnless(hasattr(os, "fork"), "needs fork()")
class ForkSafety(_TempStore):
    def run_script(self, body, timeout=8, before_import=""):
        """Runs in its own interpreter: a deadlock or crash must not take the tests down."""
        script = ("import os, shutil, sys, threading, time\n" + before_import +
                  "from pysciqlop_cache import Cache, FanoutCache\n"
                  "path = sys.argv[1]\n" + body)
        process = _python(script, self.dir, stderr=subprocess.PIPE, start_new_session=True)
        try:
            out, err = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)  # a stuck child holds the pipes
            out, err = process.communicate()
            self.fail(f"deadlock; stdout={out!r} stderr={err!r}")
        self.assertEqual(process.returncode, 0, err)
        return out.split()

    def test_subprocess_as_a_user_while_another_thread_is_in_a_transaction(self):
        # With user=, subprocess calls fork() without running the os.fork() hooks.
        self.run_script("""
import subprocess
store, inside = Cache(path), threading.Event()
def work():
    with store.transact():
        inside.set()
        time.sleep(0.3)
        store.set("k", 1)
thread = threading.Thread(target=work)
thread.start()
inside.wait()
subprocess.run([sys.executable, "-c", ""], user=os.getuid(), check=True)
thread.join()
assert store.get("k") == 1
""")

    def test_store_destroyed_during_a_fork(self):
        # This hook runs after the library's own: the forking thread owns the store.
        self.run_script("""
store = Cache(path)
pid = os.fork()
if pid == 0:
    os._exit(0)
assert os.waitpid(pid, 0)[1] == 0
thread.join()
assert Cache(path).set("k", 1)
""", before_import="""
def drop():
    global store
    del store
def drop_in_a_thread():
    global thread
    thread = threading.Thread(target=drop)
    thread.start()
    time.sleep(0.3)
os.register_at_fork(before=drop_in_a_thread)
""")

    def test_first_store_opened_in_the_child(self):
        # multiprocessing does this: the parent has only imported the library.
        self.run_script("""
pid = os.fork()
if pid == 0:
    os._exit(0 if Cache(path).set("k", 1) else 3)
assert os.waitpid(pid, 0)[1] == 0
assert Cache(path).get("k") == 1
""")

    def test_store_opened_during_a_fork(self):
        # The hook runs after the library's own, which has not seen this store.
        self.run_script("""
first = Cache(path + "/first")
pid = os.fork()
if pid == 0:
    os._exit(0 if first.set("child", 1) else 3)
assert os.waitpid(pid, 0)[1] == 0
thread.join()
""", before_import="""
def use_another_store():
    with Cache(path + "/other").transact():
        time.sleep(0.6)
        first.set("k", 1)
def hook():
    global thread
    thread = threading.Thread(target=use_another_store)
    thread.start()
    time.sleep(0.3)
os.register_at_fork(before=hook)
""")

    def test_fork_waits_for_a_store_being_opened(self):
        # The child would get a copy of SQLite in the middle of an operation.
        self.open().close()
        self.run_script(f"""
import subprocess
holder = subprocess.Popen([sys.executable, "-c", {_OUTDATED_AND_LOCKED!r}, path, "1.5"],
                          stdout=subprocess.PIPE)
holder.stdout.readline()
locked = time.monotonic()
thread = threading.Thread(target=Cache, args=(path,))
thread.start()
time.sleep(0.5)
pid = os.fork()
if pid == 0:
    os._exit(0)
waited = time.monotonic() - locked
assert waited > 1.4, f"the store was still locked after {{waited}} s"
assert os.waitpid(pid, 0)[1] == 0
thread.join()
holder.wait()
""")

    def test_child_that_cannot_reopen_a_store_goes_on(self):
        self.run_script("""
store = Cache(path + "/store")
os.rename(path + "/store", path + "/moved")  # in one step: the background thread may add a file
open(path + "/store", "w").close()
pid = os.fork()
if pid == 0:
    try:
        store.get("k")
    except RuntimeError:
        os._exit(0)
    os._exit(3)
assert os.waitpid(pid, 0)[1] == 0
""")

    def test_store_destroyed_by_the_forking_thread(self):
        # After the library's own hook: a use after free, only sure to show under ASan.
        self.run_script("""
store = Cache(path)
pid = os.fork()
if pid == 0:
    os._exit(0)
assert os.waitpid(pid, 0)[1] == 0
assert Cache(path).set("k", 1)
""", before_import="""
def drop():
    global store
    del store
os.register_at_fork(before=drop)
""")

    def test_store_destroyed_by_a_hook_in_the_child(self):
        self.run_script("""
store = Cache(path)
pid = os.fork()
if pid == 0:
    os._exit(0 if Cache(path).set("child", 1) else 3)
assert os.waitpid(pid, 0)[1] == 0
assert store.get("child") == 1
""", before_import="""
def drop():
    global store
    del store
os.register_at_fork(after_in_child=drop)
""")

    def test_failed_fork_leaves_the_store_usable(self):
        self.run_script("""
import resource
store = Cache(path)
soft, hard = resource.getrlimit(resource.RLIMIT_NPROC)
resource.setrlimit(resource.RLIMIT_NPROC, (1, hard))
try:
    pid = os.fork()
    if pid == 0:
        os._exit(0)
    os.waitpid(pid, 0)  # root has no such limit
except OSError:
    pass
hard = resource.getrlimit(resource.RLIMIT_NPROC)[1]  # macOS lowered it
resource.setrlimit(resource.RLIMIT_NPROC, (min(soft, hard), hard))
thread = threading.Thread(target=store.set, args=("k", 1))
thread.start()
thread.join()
assert store.get("k") == 1
""")

    def test_fork_while_another_thread_is_in_a_transaction(self):
        out = self.run_script("""
stores = [Cache(path + "/a"), Cache(path + "/b"), FanoutCache(path + "/c")]
entered = threading.Barrier(3)
def work(first, second):
    with first.transact():
        entered.wait()
        time.sleep(0.2)
        first.set("k", 1)
        # Taken while the fork waits: it must hold no store in the meantime.
        second.set("other", 1)
def work_fanout():
    with stores[2].transact("k"):
        entered.wait()
        time.sleep(0.1)
        stores[2].set("k", 1)
threads = [threading.Thread(target=work, args=(stores[0], stores[1])),
           threading.Thread(target=work_fanout)]
for t in threads: t.start()
entered.wait()
pid = os.fork()
if pid == 0:
    ok = all(s.get("k") == 1 for s in (stores[0], stores[2]))
    stores[1].set("child", 1)
    os._exit(0 if ok else 3)
print(os.waitpid(pid, 0)[1])
for t in threads: t.join()
for s in stores: s.set("after", 1)
print(stores[1].get("child"))
""")
        self.assertEqual(out, ["0", "1"])

    def test_fork_inside_a_transaction(self):
        out = self.run_script("""
cache = Cache(path)
with cache.transact():
    cache.set("a", b"x" * 20000)
    pid = os.fork()
if pid == 0:
    try:
        cache.set("child", 1)
        with cache.transact():
            cache.set("child2", 1)
    except BaseException as e:
        print(repr(e), flush=True)
        os._exit(1)
    os._exit(0)
print(os.waitpid(pid, 0)[1])
print(len(cache.get("a")), cache.get("child"), cache.get("child2"))
""")
        self.assertEqual(out, ["0", "20000", "1", "1"])

    def test_child_rolling_back_the_parents_transaction_keeps_its_files(self):
        out = self.run_script("""
cache = Cache(path)
try:
    with cache.transact():
        cache.set("a", b"x" * 20000)
        pid = os.fork()
        if pid == 0:
            raise KeyError
        os.waitpid(pid, 0)
except KeyError:
    os._exit(0)
print(len(cache.get("a")))
""")
        self.assertEqual(out, ["20000"])

    def test_closed_store_stays_closed(self):
        out = self.run_script("""
cache = Cache(path + "/store")
cache.close()
shutil.rmtree(path + "/store")
time.sleep(0.1)  # a joined thread can still be listed for a moment
threads = len(os.listdir("/proc/self/task")) if os.path.exists("/proc/self/task") else 0
pid = os.fork()
if pid == 0:
    try:
        cache.get("k")
    except RuntimeError as e:
        os._exit(0 if "closed" in str(e) else 2)
    os._exit(1)
print(os.waitpid(pid, 0)[1], os.path.exists(path + "/store"))
print(threads == 0 or len(os.listdir("/proc/self/task")) == threads)
""")
        self.assertEqual(out, ["0", "False", "True"])


class FanoutSettingsSurviveReopening(_TempStore):
    def test_shard_count_of_an_existing_store_wins(self):
        for created_with in (1, 5):
            with tempfile.TemporaryDirectory() as path:
                self.fill(path, created_with)
                self.check_reopening(path, created_with)

    def test_shard_count_of_a_store_that_did_not_record_it(self):
        for created_with in (1, 5):
            with tempfile.TemporaryDirectory() as path:
                self.fill(path, created_with)
                for db in Path(path).glob("*/*.db"):
                    with contextlib.closing(sqlite3.connect(db)) as raw:
                        raw.execute("DELETE FROM meta WHERE key = 'fanout_shard_count'")
                        raw.commit()
                self.check_reopening(path, created_with)

    def fill(self, path, shard_count):
        store = FanoutCache(path, shard_count=shard_count)
        store.set_many({f"k{i}": i for i in range(50)})
        store.close()

    def check_reopening(self, path, shard_count):
        for requested in ({"shard_count": 3}, {}):
            reopened = FanoutCache(path, **requested)
            self.assertEqual(reopened.shard_count(), shard_count)
            self.assertEqual(len(reopened.get_many([f"k{i}" for i in range(50)])), 50)
            reopened.close()

    def test_zero_shards_is_refused(self):
        with self.assertRaises(ValueError):
            FanoutCache(self.dir, shard_count=0)

    def test_max_size_is_remembered_like_in_a_cache(self):
        for cls in (Cache, FanoutCache):
            with tempfile.TemporaryDirectory() as path:
                cls(path, max_size=12345).close()
                store = cls(path)
                self.assertEqual(store.get_meta("max_size"), "12345")
                store.set_many({f"k{i}": b"v" * 1000 for i in range(200)})
                self.assertGreater(store.evict(), 0)
                store.close()

    def test_the_recorded_shard_count_cannot_be_overwritten(self):
        cache = self.open(FanoutCache, shard_count=1)
        with self.assertRaises(RuntimeError):
            cache.set_meta("fanout_shard_count", "4")


class StatsCountWhatGetReturned(_TempStore):
    def test_missing_file_is_a_miss(self):
        cache = self.open()
        cache.set("k", FILE_VALUE)
        self.value_files()[0].unlink()
        self.assertIsNone(cache.get("k"))
        self.assertEqual(cache.stats(), {"hits": 0, "misses": 1})


class ClosedStoreIteration(_TempStore):
    def test_iterating_a_closed_store_says_so(self):
        for cls in (Cache, FanoutCache, Index):
            with tempfile.TemporaryDirectory() as path:
                store = cls(path)
                store.close()
                with self.assertRaisesRegex(RuntimeError, "closed store"):
                    list(store)


class CheckOnlyReads(unittest.TestCase):
    """check() took the write lock while counting entries and looking at orphaned
    files, so it waited for writers and kept them out."""

    def test_check_does_not_wait_for_a_writer(self):
        for cls in (Cache, Index):
            with self.subTest(cls.__name__), tempfile.TemporaryDirectory() as tmp:
                writer, reader = cls(tmp), cls(tmp)
                writer["a"] = 1
                (Path(tmp) / "orphan").write_bytes(b"x")
                results = []
                check = threading.Thread(target=lambda: results.append(reader.check().orphaned_files))
                with writer.transact():
                    writer["b"] = 2
                    check.start()
                    check.join(5)
                    self.assertEqual(results, [1])
                self.assertEqual(reader.check(fix=True).orphaned_files, 1)
                self.assertTrue(reader.check().ok)
                writer.close()
                reader.close()


if __name__ == "__main__":
    unittest.main()
