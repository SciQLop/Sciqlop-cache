=============
How it works
=============

This page is for readers who want to know *why* they can trust the cache. You don't
need it to use the library.

The big picture
===============

.. mermaid::

    flowchart TB
        subgraph PY["Python layer (pysciqlop_cache)"]
            API["Cache / Index / FanoutCache<br/>dict API, memoize, locks, serializers"]
        end
        subgraph NB["nanobind bindings"]
            GIL["GIL released around every call"]
        end
        subgraph CORE["C++ core (header-only)"]
            STORE["_Store&lt;DiskStorage, Policies...&gt;<br/>one mutex per instance"]
            FS["FanoutStore (N shards)"]
        end
        subgraph DISK["On disk (one directory per store)"]
            DB[("SQLite database, WAL mode<br/>keys, metadata, small values")]
            BLOBS["ab/cd/&lt;uuid&gt;-&lt;pid&gt;<br/>value files (values &gt; max_blob_size)"]
        end
        API --> NB --> STORE --> DB
        STORE --> BLOBS
        FS --> STORE

One store is one directory: a SQLite database plus zero or more value files. Python
never touches the disk directly. Every operation goes through the C++ ``_Store``, which
is assembled at compile time from policies (``WithExpiration``, ``WithEviction``,
``WithTags``, ``WithStats``). ``Index`` is ``_Store`` with no policy, so it pays nothing
for features it doesn't use.

How values are stored
=====================

Values take one of two paths, chosen by size:

.. mermaid::

    flowchart LR
        S["set(key, value)"] --> Q{value ≤ max_blob_size?<br/>(8 KB by default)}
        Q -->|yes| B["stored inside the<br/>database row"]
        Q -->|no| F["written to a new value file<br/>(exclusive create, uuid+pid name)"]
        F --> R["the row stores the file's<br/>relative path and size"]

- **Small values (up to** ``max_blob_size``, **8 KB by default)** live inside the SQLite
  row: one transaction, nothing else on disk.
- **Large values** get their own file, named ``<uuid>-<pid>`` and spread over a
  two-level directory tree (``ab/cd/…``). The row keeps the *relative* path, so the
  whole cache directory can be moved or copied.
- **Reads** of values above 20 KB are memory-mapped: the bytes are not copied until
  your code uses them. Files up to 20 KB are read into memory instead: for them a
  mapping (``mmap``, a page fault, and an ``munmap`` that interrupts every CPU the
  process ran on) costs more than the copy. Above that, the copy loses: fresh heap
  memory faults one 4 KB page at a time. The last 128 loaded values stay in memory, so
  reading one again costs no file access.

Why not put everything in SQLite? Every write goes through SQLite's write-ahead log, so
large values would churn it, and every read would copy them. Files and ``mmap`` avoid
both.

The write path
--------------

.. mermaid::

    sequenceDiagram
        participant U as Your code
        participant S as _Store
        participant D as DiskStorage
        participant Q as SQLite (WAL)

        U->>S: set(key, big_value)
        S->>D: store(value)
        D->>D: create ab/cd/<uuid>-<pid> exclusively, write, close
        D-->>S: relative path
        S->>S: lock, BEGIN EXCLUSIVE
        S->>Q: insert or update the row (key, path, size, ...)
        Note over S,Q: a trigger queues the old file<br/>in the trash table, same transaction
        S->>Q: COMMIT

The file is written before the lock is taken, so a slow disk only delays the call that
writes to it. Inside a ``transact()`` block the lock is already held.

Three properties follow from this order:

1. **A row only ever points at a complete file.** The file is written and closed
   before the row that references it commits.
2. **A replaced or deleted file is never removed right away.** A trigger queues its path
   in a ``trash`` table, in the same transaction as the row change. The background
   thread deletes it 5 seconds later. A reader in another process that read the old
   path just before the commit can still open it. And if a user transaction rolls back,
   the trash entry rolls back too, so the file survives with its row.
3. **File names are unique per store.** A random UUID plus the process id, created with
   an exclusive open, so a name clash can never overwrite live data.

A value that can't be written (full disk, quota, permissions) raises :class:`OSError`
with the real error, and nothing is stored.

Thread safety
=============

- Each store instance has one mutex, and every public operation takes it. Sharing one
  ``Cache`` between threads is safe.
- The bindings **release the GIL** around every call into C++. A thread waiting for the
  store never blocks your other Python threads.
- Key iteration takes a snapshot of the keys under the lock, then iterates without it:
  iterating never blocks writers.
- The background thread never takes the store mutex.

Process safety
==============

Several processes can open the same cache directory:

- SQLite runs in **WAL mode**, with a 600 s busy timeout. Readers never block writers,
  and writers take turns.
- Every write that reads before it writes (replacing an entry, ``delete``, ``pop``,
  ``incr``, tag eviction) runs inside a ``BEGIN EXCLUSIVE`` transaction, so it is atomic
  across processes.
- The entry count, total size and file size are kept in the database by triggers, in the
  same transaction as each row change. They are exact across processes, and ``len()``
  is O(1).

Fork safety
-----------

``fork()`` only copies the calling thread: a naive child would inherit locked mutexes
and a SQLite connection it must not use. Every live store registers ``pthread_atfork``
handlers:

- **before the fork**, the background thread is stopped and the store mutex is taken, so
  the fork happens in a quiet state;
- **in the parent**, everything resumes;
- **in the child**, the mutex is reset, the SQLite connection is reopened, the background
  thread restarts, and the random generator for file names is reseeded. Without that,
  parent and children would generate the same file names.

A thread inside a ``transact()`` block holds the store mutex and needs the GIL to finish.
So in Python, the wait for running transactions happens just before the fork with the GIL
released. ``os.fork()`` returns once they end. A child forked inside a ``transact()``
block doesn't own that transaction: leaving the block there commits nothing, and the
parent's transaction goes on. A store closed before the fork stays closed in the child.

One-shot ``fork → work → exit`` patterns and long-lived forked worker pools are both
covered by regression tests.

Self-healing
============

The design assumes crashes and races *will* happen, and makes them cheap:

.. mermaid::

    flowchart TB
        subgraph automatic["Automatic"]
            R1["get() can't load a file: retry,<br/>re-reading the row's current path"]
            R2["row confirmed dangling (file gone)<br/>→ the row is deleted"]
            R3["background thread: checkpoint the WAL,<br/>evict expired and LRU entries,<br/>drain the trash"]
        end
        subgraph ondemand["On demand: cache.check(fix=True)"]
            C1["SQLite integrity check"]
            C2["dangling rows → deleted"]
            C3["orphaned files → removed"]
            C4["size mismatches → corrected"]
            C5["counters recomputed"]
        end

- **A crash in the middle of a write?** The row never committed, so it never pointed at
  the file. ``check()`` finds the orphaned file, and it doesn't count in ``volume()``.
- **Is** ``check(fix=True)`` **safe while other processes write?** Yes. It looks at the
  suspicious files a second time under the write lock before removing them, and leaves
  value files younger than a minute alone: one may belong to a write in progress.
- **A crash after a commit, before the trash is drained?** The trash entry is in the
  database. The next process's background thread finishes the job.
- **A transient error never becomes data loss.** If a file exists but can't be opened
  (out of file descriptors, permissions), ``get()`` reports a miss and keeps the row.

The background thread
=====================

Each store runs a background thread that, about once per second:

1. checkpoints the WAL without blocking writers (under heavy writes, the writer's own
   checkpoint keeps the WAL around 16 MB, more on a slow disk or when several processes
   write nonstop: see :ref:`big-wal`);
2. writes out the reads recorded since the last tick (see below);
3. deletes expired entries and, when ``max_size`` is exceeded, evicts the
   least-recently-used entries, 1000 per transaction so other writers get their turn;
4. drains the trash table.

With a ``max_size`` set, ``get()`` doesn't write the entry's last use to the database.
It notes it in memory, and the background thread writes all of them in one transaction
just before it evicts. ``evict()`` and ``close()`` write them out too. A read is
therefore never a write: it costs the same as on an unlimited cache, and it doesn't wait
behind another process's write transaction. Another process sees a read at most about a
second late, which only shifts the LRU order a little.

Durability settings
===================

Connections run with ``journal_mode=WAL``, ``synchronous=NORMAL``,
``cache_size=10000``, ``temp_store=MEMORY``,
``mmap_size=256MB``, ``recursive_triggers=ON`` and a 600 s busy timeout.
``synchronous=NORMAL`` trades the durability of the very last transaction on a power
loss for much higher throughput. A process crash or a clean exit loses nothing.

With ``NORMAL``, the first commit after each checkpoint still waits for the disk while it
holds the write lock. ``Cache`` and ``FanoutCache`` skip that sync, so a busy disk doesn't
make other processes wait: they commit with ``synchronous=OFF``. Their checkpoints still
sync, without the write lock, although other threads using the same store object may wait
for the checkpoint of a big WAL. The price: a
power cut within about a second of a checkpoint can damage the database, and the cache then
starts again empty. ``Index`` and ``FanoutIndex`` keep ``NORMAL``.

.. _big-wal:

Several processes that never pause
==================================

SQLite can start the WAL again from its beginning only once all of it is copied to the
database. While other processes write, a normal checkpoint never gets there, and the WAL
grew by 150 MB per second with three of them. So when it passes 64 MB, a store
finishes the job. A ``Cache`` does it in three steps:

1. a normal checkpoint copies most of it and syncs, without the write lock;
2. a second one takes the write lock and copies what was added meanwhile, without
   syncing. That takes a few milliseconds;
3. the database file is synced, without the lock.

A power cut before the third step could damage the database. An ``Index`` can't start
again, so it syncs the database before the second step, and once more during it: other
processes then wait for the disk, but little is left to sync.

How big the WAL gets depends on the disk, since more is written while a slow one syncs.
Three processes that store 8 KB values without a pause reach about 30 MB on a fast disk,
and 100 to 150 MB when a sync takes 10 ms. When it takes 50 ms, a ``Cache`` reaches about
120 MB and an ``Index`` 280 MB.

The second step waits for older reads to end, for 50 ms at most, and tries again 5 s
later at the earliest. So the WAL still grows during one very long read, as with any
SQLite database. When a long transaction is in the way instead, such as a big
``set_many()``, the store tries again soon.

Tests
=====

The suite includes multi-process stress tests, fork-safety reproducers for every past
bug, torture tests, property-based (hypothesis) tests, and sanitizer builds (address,
undefined behaviour, threads). A failure mode that ever shipped comes back as a
regression test.
