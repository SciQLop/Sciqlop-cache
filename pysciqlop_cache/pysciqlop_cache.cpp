#include "sciqlop_cache/sciqlop_cache.hpp"
#include "buffer_codecs.hpp"

#include <functional>
#include <compare>
#include <algorithm>
#include <nanobind/nanobind.h>
#include <nanobind/ndarray.h>
#include <nanobind/stl/chrono.h>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/pair.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/tuple.h>
#include <nanobind/stl/vector.h>

#include <fmt/ranges.h>

#include <cstring>
#include <deque>
#include <limits>
#include <span>
#include <tuple>

using namespace std::chrono_literals;

namespace nb = nanobind;
using namespace nb::literals;

using OptDuration = std::optional<std::chrono::system_clock::duration>;
using OptString = std::optional<std::string>;

// Buffer-protocol views acquired with the GIL held and released together
// when this goes out of scope (also with the GIL held). What they point to
// stays valid in between, so it can be read or written with the GIL released.
class PyBufferViews
{
    std::vector<Py_buffer> _views;

public:
    PyBufferViews() = default;
    PyBufferViews(const PyBufferViews&) = delete;
    PyBufferViews& operator=(const PyBufferViews&) = delete;
    ~PyBufferViews()
    {
        for (auto& view : _views)
            PyBuffer_Release(&view);
    }

    std::span<char> acquire(nb::handle obj, int flags)
    {
        Py_buffer view;
        if (PyObject_GetBuffer(obj.ptr(), &view, flags) != 0)
            throw nb::python_error();
        _views.push_back(view);
        return { static_cast<char*>(view.buf), static_cast<std::size_t>(view.len) };
    }
};

// A value is either bytes or a list/tuple of buffer objects (e.g. a pickle
// header plus out-of-band array buffers), written as their concatenation
// without joining them first. Built and destroyed with the GIL held; visit()
// runs with the GIL released, so set/add never hold the GIL while blocking on
// the store mutex or writing the value.
class PyPayload
{
    PyBufferViews _views;
    std::optional<std::span<const char>> _bytes;
    ByteChunks _chunks;

public:
    explicit PyPayload(nb::handle value)
    {
        if (PyBytes_Check(value.ptr()))
        {
            _bytes.emplace(PyBytes_AS_STRING(value.ptr()),
                           static_cast<std::size_t>(PyBytes_GET_SIZE(value.ptr())));
            return;
        }
        if (!PyList_Check(value.ptr()) && !PyTuple_Check(value.ptr()))
            throw nb::type_error("value must be bytes or a list of buffer objects");
        for (nb::handle item : nb::borrow<nb::sequence>(value))
            _chunks.parts.push_back(_views.acquire(item, PyBUF_ANY_CONTIGUOUS));
    }

    decltype(auto) visit(auto&& fn) const
    {
        if (_bytes)
            return fn(*_bytes);
        return fn(_chunks);
    }
};

struct DecodeJob
{
    BufferCodec codec;
    std::span<const char> stored;
    std::size_t raw_size;
    std::span<char> dst = {};
};

static DecodeJob _checked_decode_job(std::span<const char> src, nb::handle job)
{
    auto [codec, offset, stored_size, raw_size]
        = nb::cast<std::tuple<int, std::size_t, std::size_t, std::size_t>>(job);
    if (offset > src.size() || stored_size > src.size() - offset)
        throw nb::value_error("pickle-oob buffer lies outside the stored value");
    DecodeJob checked { static_cast<BufferCodec>(codec), src.subspan(offset, stored_size), raw_size };
    if (auto error = check_stored_buffer(checked.codec, checked.stored, raw_size))
        throw nb::value_error(fmt::format("pickle-oob buffer codec {}: {}", codec, *error).c_str());
    return checked;
}

// Decodes each (codec, offset, stored_size, raw_size) job of `src` (pickle-oob
// loads) into a fresh buffer from `alloc(raw_size)`, and returns them. Every
// job is validated first, with the GIL held and before anything is
// allocated, so a corrupt value raises instead of allocating a bogus size or
// touching memory out of bounds; the copies then run with the GIL released.
static nb::list decode_buffers(nb::handle src_obj, nb::sequence jobs, nb::callable alloc)
{
    PyBufferViews views;
    auto src = views.acquire(src_obj, PyBUF_ANY_CONTIGUOUS);
    std::vector<DecodeJob> checked;
    for (nb::handle job : jobs)
        checked.push_back(_checked_decode_job(src, job));
    nb::list buffers;
    for (auto& job : checked)
    {
        nb::object dst = alloc(job.raw_size);
        job.dst = views.acquire(dst, PyBUF_WRITABLE | PyBUF_ANY_CONTIGUOUS);
        if (job.dst.size() != job.raw_size)
            throw nb::value_error("alloc() returned a buffer of the wrong size");
        buffers.append(dst);
    }
    std::optional<std::string> error;
    {
        nb::gil_scoped_release release;
        for (const auto& job : checked)
            if ((error = decode_buffer(job.codec, job.stored, job.dst)))
                break;
    }
    if (error)
        throw nb::value_error(("pickle-oob buffer: " + *error).c_str());
    return buffers;
}

// Returns the parts to store instead of `src`, or None when blosc2 is not
// built in or no piece of `src` gets at least `min_ratio` times smaller. A
// part is a Buffer, or the (start, end) of the bytes of `src` to store as they
// are. Runs with the GIL released.
static nb::object compress_buffer([[maybe_unused]] nb::handle src_obj,
                                  [[maybe_unused]] int typesize, double min_ratio)
{
    if (!(min_ratio > 0.0))
        throw nb::value_error("min_ratio must be > 0");
#ifdef SCIQLOP_CACHE_WITH_BLOSC2
    PyBufferViews views;
    auto src = views.acquire(src_obj, PyBUF_ANY_CONTIGUOUS);
    std::optional<std::vector<StoredPart>> parts;
    {
        nb::gil_scoped_release release;
        parts = blosc2_compress(src, typesize, min_ratio);
    }
    if (parts)
    {
        nb::list result;
        for (auto& part : *parts)
        {
            result.append(nb::cast(Buffer(std::move(part.bytes))));
            if (!part.source.empty())
            {
                auto start = static_cast<std::size_t>(part.source.data() - src.data());
                result.append(nb::make_tuple(start, start + part.source.size()));
            }
        }
        return result;
    }
#endif
    return nb::none();
}

template <typename T>
inline void _set_item_impl(T& c, const std::string& key, nb::handle value,
                            OptDuration expire = std::nullopt,
                            OptString tag = std::nullopt)
{
    PyPayload payload(value);
    nb::gil_scoped_release release;
    payload.visit([&](const auto& data) {
        if (expire && tag)
            c.set(key, data, *expire, *tag);
        else if (expire)
            c.set(key, data, *expire);
        else if (tag)
            c.set(key, data, *tag);
        else
            c.set(key, data);
    });
}

// (key, payload) pairs, each payload bytes or a list of buffers (see
// PyPayload). A deque: PyPayload can't move, and emplace_back never moves.
using PyItems = std::deque<std::pair<std::string, PyPayload>>;

static PyItems _py_items(nb::handle items)
{
    PyItems out;
    for (nb::handle item : nb::borrow<nb::sequence>(items))
    {
        auto [key, value] = nb::cast<std::pair<std::string, nb::handle>>(item);
        out.emplace_back(std::piecewise_construct, std::forward_as_tuple(std::move(key)),
                         std::forward_as_tuple(value));
    }
    return out;
}

// One store call and one GIL release for the whole batch: a Python loop over
// set() paid both per item (~8 vs ~4 us/item for 100k small values).
template <typename T>
inline void _set_many_impl(T& c, nb::handle items, OptDuration expire = std::nullopt,
                           OptString tag = std::nullopt)
{
    auto batch = _py_items(items);
    nb::gil_scoped_release release;
    if constexpr (requires { c.set_many(batch, std::optional<std::chrono::duration<double>> {}, tag); })
    {
        c.set_many(batch, std::optional<std::chrono::duration<double>> { expire }, tag);
    }
    else
        c.set_many(batch);
}

// A value up to max_blob_size comes back as bytes: one Python object, where a
// Buffer plus the memoryview Python then takes of it cost more than reading a
// small value (~0.3 of ~1.3 us per item). Bigger values stay zero-copy Buffers.
template <typename T>
inline nb::list _get_many_impl(T& c, const std::vector<std::string>& keys)
{
    std::vector<std::optional<Buffer>> values;
    std::size_t small_max = 0;
    {
        nb::gil_scoped_release release;
        values = c.get_many(keys);
        small_max = c.file_size_threshold();
    }
    nb::list out;
    for (auto& value : values)
    {
        if (!value)
            out.append(nb::none());
        else if (value->size() <= small_max)
            out.append(nb::bytes(value->data(), value->size()));
        else
            out.append(nb::cast(std::move(*value)));
    }
    return out;
}

template <typename T>
inline bool _add_item_impl(T& c, const std::string& key, nb::handle value,
                            OptDuration expire = std::nullopt,
                            OptString tag = std::nullopt)
{
    PyPayload payload(value);
    nb::gil_scoped_release release;
    return payload.visit([&](const auto& data) {
        if (expire && tag)
            return c.add(key, data, *expire, *tag);
        else if (expire)
            return c.add(key, data, *expire);
        else if (tag)
            return c.add(key, data, *tag);
        return c.add(key, data);
    });
}

template <typename T>
inline bool _touch_impl(T& c, const std::string& key, OptDuration expire)
{
    nb::gil_scoped_release release;
    if (expire)
        return c.touch(key, *expire);
    return c.touch(key);
}

template <typename T>
inline void _simple_set_item(T& s, const std::string& key, nb::handle value)
{
    PyPayload payload(value);
    nb::gil_scoped_release release;
    payload.visit([&](const auto& data) { s.set(key, data); });
}

template <typename T>
inline bool _simple_add_item(T& s, const std::string& key, nb::handle value)
{
    PyPayload payload(value);
    nb::gil_scoped_release release;
    return payload.visit([&](const auto& data) { return s.add(key, data); });
}

static bool _is_text(nb::handle obj)
{
    return PyUnicode_CheckExact(obj.ptr()) || PyBytes_CheckExact(obj.ptr());
}

// RecursionError on a very deep tuple, as from pickle, not a stack overflow.
struct RecursionGuard
{
    RecursionGuard()
    {
        if (Py_EnterRecursiveCall(" while encoding a key"))
            nb::raise_python_error();
    }
    ~RecursionGuard() { Py_LeaveRecursiveCall(); }
    RecursionGuard(const RecursionGuard&) = delete;
};

struct KeyPart
{
    Py_hash_t hash;
    PyObject* object;
    auto operator<=>(const KeyPart&) const = default;
};

static void _collect_key_parts(nb::handle obj, std::vector<KeyPart>& parts)
{
    if (_is_text(obj))
        return parts.push_back({ PyObject_Hash(obj.ptr()), obj.ptr() });
    if (!PyTuple_CheckExact(obj.ptr()) || PyTuple_GET_SIZE(obj.ptr()) == 0)
        return;
    RecursionGuard guard;
    parts.push_back({ reinterpret_cast<Py_hash_t>(obj.ptr()), obj.ptr() });
    for (nb::handle item : nb::borrow<nb::tuple>(obj))
        _collect_key_parts(item, parts);
}

// True when no string has an equal twin and no tuple appears twice. Compares
// hashes: a collision only costs a needless rebuild.
static bool _strings_already_shared(nb::handle obj)
{
    std::vector<KeyPart> parts;
    parts.reserve(32);
    _collect_key_parts(obj, parts);
    std::sort(parts.begin(), parts.end());
    return std::adjacent_find(parts.begin(), parts.end(), [](const KeyPart& a, const KeyPart& b) {
        return a.hash == b.hash && (a.object != b.object || PyTuple_CheckExact(a.object));
    }) == parts.end();
}

static nb::object _share_strings(nb::handle obj, nb::dict& seen)
{
    if (_is_text(obj))
    {
        if (!seen.contains(obj))
            seen[obj] = obj;
        return seen[obj];
    }
    if (!PyTuple_CheckExact(obj.ptr()))
        return nb::borrow(obj);
    RecursionGuard guard;
    nb::list items;
    for (nb::handle item : nb::borrow<nb::tuple>(obj))
        items.append(_share_strings(item, seen));
    return nb::steal(PySequence_Tuple(items.ptr()));
}

// pickle writes a repeated *object* as a reference, so equal tuples pickled
// differently depending on how they were built: ("ab", "ab") with one string or
// with two equal ones. Returns `obj` with its equal strings (and bytes) made one
// object and its tuples separate ones, recursively. A tuple without repeats
// pickles as before. In C++ because every tuple key goes through it.
static nb::object with_shared_strings(nb::handle obj)
{
    if (_strings_already_shared(obj))
        return nb::borrow(obj);
    nb::dict seen;
    return _share_strings(obj, seen);
}

template <typename T>
inline void _overwrite_value_impl(T& c, const std::string& key, nb::handle value)
{
    PyPayload payload(value);
    nb::gil_scoped_release release;
    payload.visit([&](const auto& data) { c.overwrite_value(key, data); });
}

// SQLite takes milliseconds in an int; a bigger float (inf included) would be
// undefined behaviour, and turned into "don't wait".
static int _timeout_ms(double seconds)
{
    if (!(seconds > 0))
        return 0;
    constexpr int max_ms = std::numeric_limits<int>::max();
    return seconds < max_ms / 1000.0 ? static_cast<int>(seconds * 1000.0) : max_ms;
}

template <typename CursorType>
void bind_key_cursor(nb::module_& m, const char* name)
{
    nb::class_<CursorType>(m, name)
        .def("__iter__", [](nb::handle self) { return self; })
        // Release GIL so other threads can run between cursor steps. Without
        // this, an iter loop monopolizes the GIL while holding the store mutex
        // → any other thread calling into C++ deadlocks.
        .def("__next__", [](CursorType& c) -> std::string {
            std::optional<std::string> val;
            {
                nb::gil_scoped_release release;
                val = c.next();
            }
            if (!val) throw nb::stop_iteration();
            return *val;
        });
}

// CPython buffer-protocol getbuffer slot for Buffer. Exporting the protocol
// on the type itself (rather than hand-rolling a Py_buffer + capsule and
// building the memoryview via PyMemoryView_FromBuffer) keeps the INCREF/DECREF
// of the exporter object balanced: PyBuffer_FillInfo INCREFs `exporter` into
// view->obj, and PyBuffer_Release (called when the memoryview is released or
// collected) DECREFs it back. The old capsule-based approach lost this
// balance because PyMemoryView_FromBuffer clears the managed buffer's `obj`
// after FillInfo already bumped its refcount, so the capsule (and the mmap
// it kept alive) leaked forever — one fd + one mapping per distinct
// file-backed key, immune to release()/gc.collect()/Cache destruction.
static int Buffer_getbuffer(PyObject* exporter, Py_buffer* view, int flags)
{
    Buffer* b = nullptr;
    if (!nb::try_cast<Buffer*>(nb::handle(exporter), b, false) || !b || !*b)
    {
        PyErr_SetString(PyExc_BufferError, "Cannot create memory view of invalid buffer");
        view->obj = nullptr;
        return -1;
    }
    return PyBuffer_FillInfo(view, exporter, const_cast<char*>(b->data()),
                              (Py_ssize_t) b->size(), 1, flags);
}

// Docstrings of the methods only implemented here (the Python classes
// document the ones they override).
namespace doc
{
static constexpr const char* count = "Number of entries (O(1): a counter kept in the database).";
static constexpr const char* size = "Total size of the stored values, in bytes.";
static constexpr const char* volume = "Bytes used on disk: the database plus the value files.";
static constexpr const char* max_blob_size = "Values up to this many bytes are stored in the database, bigger ones as\nfiles. Set with the ``max_blob_size`` constructor argument (default 8192).";
static constexpr const char* evict_tag = "Remove every entry stored with ``tag``. Returns how many were removed.";
static constexpr const char* expire_and_tag = "The (expire_time, tag) of ``key``, or None if it is missing.";
static constexpr const char* get_meta = "A value from the store's own metadata table (not a cache entry), or None.";
static constexpr const char* set_meta = "Store a string in the store's own metadata table (not a cache entry).";
static constexpr const char* set_max_cache_size = "Set the LRU size limit in bytes (0 = unlimited). For a FanoutCache\nthe limit applies to each shard.";
static constexpr const char* reset_stats = "Reset the hit and miss counters to zero.";
static constexpr const char* shard_count = "Number of shards.";
static constexpr const char* path = "The directory of the store.";
static constexpr const char* stats = "Hit and miss counters, as ``{\"hits\": ..., \"misses\": ...}``.";
static constexpr const char* exists = "True if ``key`` is stored (and, for a Cache, not expired).";
static constexpr const char* clear = "Remove every entry.";
static constexpr const char* check = "Verify the store: SQLite integrity, dangling rows, orphaned files, sizes\nand counters. With ``fix=True``, also repair what it can.";
} // namespace doc

static constexpr const char* close_doc
    = "Close the cache's SQLite connection and stop its background thread.\n\n"
      "Not required: this already happens automatically when the object is\n"
      "garbage-collected. Provided for diskcache-compatible cleanup code\n"
      "(an explicit close() in a finally: block). `with cache:` does NOT\n"
      "call this. Safe to call more than once. Any operation on the cache\n"
      "after calling this raises RuntimeError.";

NB_MODULE(_pysciqlop_cache, m)
{
    m.doc() = R"pbdoc(
        _pysciqlop_cache
        ----------------

    )pbdoc";

#ifdef SCIQLOP_CACHE_WITH_BLOSC2
    blosc2_runtime::install();
#endif
    m.attr("BLOSC2_AVAILABLE") = blosc2_available;
    m.def("decode_buffers", &decode_buffers, "src"_a, "jobs"_a, "alloc"_a,
          "Decode each (codec, offset, stored_size, raw_size) job of src into alloc(raw_size).");
    m.def("compress_buffer", &compress_buffer, "src"_a, "typesize"_a, "min_ratio"_a,
          "Parts to store for src: blosc2 Buffers and (start, end) ranges of src, or None if not worth it.");

    m.def("_with_shared_strings", &with_shared_strings, "obj"_a,
          "obj with equal strings inside tuples made one object, so equal keys pickle the same.");
    wait_without_host_lock = [](const std::function<void()>& wait) {
        if (!Py_IsInitialized() || !PyGILState_Check())
            return wait();
        nb::gil_scoped_release release;
        wait();
    };
    m.def("_quiesce_for_fork", &quiesce_for_fork, nb::call_guard<nb::gil_scoped_release>(),
          "Lock every open store, waiting for running transactions without the GIL.");
    m.def("_resume_after_fork", &resume_after_fork, "Undo _quiesce_for_fork() in the parent.");

    bind_key_cursor<Cache::KeyCursor>(m, "CacheKeyCursor");
    bind_key_cursor<Index::KeyCursor>(m, "IndexKeyCursor");
    bind_key_cursor<FanoutCache::KeyCursor>(m, "FanoutCacheKeyCursor");
    bind_key_cursor<FanoutIndex::KeyCursor>(m, "FanoutIndexKeyCursor");

    static PyType_Slot buffer_slots[] = {
        { Py_bf_getbuffer, (void*) Buffer_getbuffer },
        { 0, nullptr },
    };

    nb::class_<Buffer>(m, "Buffer", nb::type_slots(buffer_slots))
        .def("memoryview",
             [](nb::handle self) -> nb::object
             {
                 Buffer& b = nb::cast<Buffer&>(self);

                 // An empty value is valid (a serializer may return b""), but an
                 // empty Buffer tests false, so this comes before the check.
                 if (b.size() == 0) {
                     return nb::steal(PyMemoryView_FromMemory(nullptr, 0, PyBUF_READ));
                 }

                 if (!b) {
                     throw std::runtime_error("Cannot create memory view of invalid buffer");
                 }

                 return nb::steal(PyMemoryView_FromObject(self.ptr()));
             });


    nb::class_<Cache::CheckResult>(m, "CacheCheckResult")
        .def_ro("ok", &Cache::CheckResult::ok)
        .def_ro("orphaned_files", &Cache::CheckResult::orphaned_files)
        .def_ro("dangling_rows", &Cache::CheckResult::dangling_rows)
        .def_ro("size_mismatches", &Cache::CheckResult::size_mismatches)
        .def_ro("counters_consistent", &Cache::CheckResult::counters_consistent)
        .def_ro("sqlite_integrity_ok", &Cache::CheckResult::sqlite_integrity_ok);

    nb::class_<Index::CheckResult>(m, "IndexCheckResult")
        .def_ro("ok", &Index::CheckResult::ok)
        .def_ro("orphaned_files", &Index::CheckResult::orphaned_files)
        .def_ro("dangling_rows", &Index::CheckResult::dangling_rows)
        .def_ro("size_mismatches", &Index::CheckResult::size_mismatches)
        .def_ro("counters_consistent", &Index::CheckResult::counters_consistent)
        .def_ro("sqlite_integrity_ok", &Index::CheckResult::sqlite_integrity_ok);

    nb::class_<Cache::TransactionGuard>(m, "CacheTransactionGuard")
        .def("commit", &Cache::TransactionGuard::commit,
             nb::call_guard<nb::gil_scoped_release>())
        .def("rollback", &Cache::TransactionGuard::rollback,
             nb::call_guard<nb::gil_scoped_release>());

    nb::class_<Index::TransactionGuard>(m, "IndexTransactionGuard")
        .def("commit", &Index::TransactionGuard::commit,
             nb::call_guard<nb::gil_scoped_release>())
        .def("rollback", &Index::TransactionGuard::rollback,
             nb::call_guard<nb::gil_scoped_release>());

    nb::exception<busy_error>(m, "Timeout", PyExc_RuntimeError);
    nb::exception<corrupted_error>(m, "CorruptedError", PyExc_RuntimeError);

    // nanobind maps std::system_error to RuntimeError; OSError(errno, msg)
    // keeps the errno and lets Python pick the subclass (PermissionError...).
    nb::register_exception_translator(
        [](const std::exception_ptr& p, void*)
        {
            try
            {
                std::rethrow_exception(p);
            }
            catch (const std::system_error& e)
            {
                PyObject* args = Py_BuildValue("(is)", e.code().value(), e.what());
                PyErr_SetObject(PyExc_OSError, args);
                Py_XDECREF(args);
            }
        });

    nb::class_<Cache>(m, "Cache")
        .def(
            "__init__",
            [](Cache* self, const std::string& cache_path, size_t max_size, double timeout)
            {
                nb::gil_scoped_release release;
                new (self) Cache(cache_path, max_size, _timeout_ms(timeout));
            },
            "cache_path"_a = ".cache/", "max_size"_a = 0, "timeout"_a = 600.0)
        .def("count", &Cache::count, doc::count, nb::call_guard<nb::gil_scoped_release>())
        .def("__len__", &Cache::count, nb::call_guard<nb::gil_scoped_release>())
        .def("set", _set_item_impl<Cache>, nb::arg("key"), nb::arg("value"),
             nb::arg("expire") = nb::none(), nb::arg("tag") = nb::none())
        .def(
            "__setitem__", [](Cache& c, const std::string& key, nb::handle buffer)
            { _set_item_impl(c, key, buffer); }, nb::arg("key"), nb::arg("value"))
        .def("max_blob_size", &Cache::file_size_threshold, doc::max_blob_size)
        .def("_set_max_blob_size", &Cache::set_file_size_threshold, nb::arg("bytes"))
        .def("get", &Cache::get, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_set_many", _set_many_impl<Cache>, nb::arg("items"),
             nb::arg("expire") = nb::none(), nb::arg("tag") = nb::none())
        .def("_get_many", _get_many_impl<Cache>, nb::arg("keys"))
        .def("__getitem__", &Cache::get, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("keys", &Cache::keys, nb::call_guard<nb::gil_scoped_release>())
        .def("iterkeys", &Cache::iterkeys, nb::keep_alive<0, 1>(),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_edge_key", &Cache::edge_key, nb::arg("last"), nb::call_guard<nb::gil_scoped_release>())
        .def("_txn_serial", [](Cache& s, const std::string&) { return s.txn_serial(); }, nb::arg("meta_key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_get_with_meta", &Cache::get_with_meta, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_pop_with_meta", &Cache::pop_with_meta, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_overwrite_value", _overwrite_value_impl<Cache>, nb::arg("key"), nb::arg("value"))
        .def("exists", &Cache::exists, doc::exists, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("add", _add_item_impl<Cache>, nb::arg("key"), nb::arg("value"),
             nb::arg("expire") = nb::none(), nb::arg("tag") = nb::none())
        .def("delete", &Cache::del, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("pop", &Cache::pop, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("touch", _touch_impl<Cache>, nb::arg("key"), nb::arg("expire") = nb::none())
        .def("expire_and_tag", &Cache::expire_and_tag, doc::expire_and_tag, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("expire", &Cache::expire, nb::call_guard<nb::gil_scoped_release>())
        .def("evict", &Cache::evict, nb::call_guard<nb::gil_scoped_release>())
        .def("evict_tag", &Cache::evict_tag, doc::evict_tag, nb::arg("tag"), nb::call_guard<nb::gil_scoped_release>())
        .def("_keys_with_tag", &Cache::keys_with_tag, nb::arg("tag"), nb::call_guard<nb::gil_scoped_release>())
        .def("incr", &Cache::incr, nb::arg("key"), nb::arg("delta") = 1,
             nb::arg("default_value") = 0,
             nb::call_guard<nb::gil_scoped_release>())
        .def("decr", &Cache::decr, nb::arg("key"), nb::arg("delta") = 1,
             nb::arg("default_value") = 0,
             nb::call_guard<nb::gil_scoped_release>())
        .def("clear", &Cache::clear, doc::clear, nb::call_guard<nb::gil_scoped_release>())
        .def("check", &Cache::check, doc::check, nb::arg("fix") = false, nb::call_guard<nb::gil_scoped_release>())
        .def("set_meta", &Cache::set_meta, doc::set_meta, nb::arg("key"), nb::arg("value"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("get_meta", &Cache::get_meta, doc::get_meta, nb::arg("key"), nb::call_guard<nb::gil_scoped_release>())
        .def("size", &Cache::size, doc::size, nb::call_guard<nb::gil_scoped_release>())
        .def("volume", &Cache::volume, doc::volume, nb::call_guard<nb::gil_scoped_release>())
        .def("set_max_cache_size", &Cache::set_max_cache_size, doc::set_max_cache_size, nb::arg("value"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("path", [](Cache& c) { return c.path().string(); }, doc::path)
        .def("stats", [](Cache& c) {
            auto s = [&] { nb::gil_scoped_release release; return c.stats(); }();
            nb::dict d;
            d["hits"] = s.hits;
            d["misses"] = s.misses;
            return d;
        }, doc::stats)
        .def("reset_stats", &Cache::reset_stats, doc::reset_stats, nb::call_guard<nb::gil_scoped_release>())
        .def("close", &Cache::close, close_doc, nb::call_guard<nb::gil_scoped_release>())
        .def("begin_user_transaction", &Cache::begin_user_transaction, nb::keep_alive<0, 1>(),
             nb::call_guard<nb::gil_scoped_release>());

    nb::class_<Index>(m, "Index")
        .def(nb::init<const std::string&>(), "path"_a = ".index/",
             nb::call_guard<nb::gil_scoped_release>())
        .def("count", &Index::count, doc::count, nb::call_guard<nb::gil_scoped_release>())
        .def("__len__", &Index::count, nb::call_guard<nb::gil_scoped_release>())
        .def("set", _simple_set_item<Index>, nb::arg("key"), nb::arg("value"))
        .def("__setitem__", _simple_set_item<Index>, nb::arg("key"), nb::arg("value"))
        .def("max_blob_size", &Index::file_size_threshold, doc::max_blob_size)
        .def("_set_max_blob_size", &Index::set_file_size_threshold, nb::arg("bytes"))
        .def("get", &Index::get, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_set_many", [](Index& s, nb::handle items) { _set_many_impl(s, items); }, nb::arg("items"))
        .def("_get_many", _get_many_impl<Index>, nb::arg("keys"))
        .def("__getitem__", &Index::get, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("keys", &Index::keys, nb::call_guard<nb::gil_scoped_release>())
        .def("iterkeys", &Index::iterkeys, nb::keep_alive<0, 1>(),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_edge_key", &Index::edge_key, nb::arg("last"), nb::call_guard<nb::gil_scoped_release>())
        .def("_txn_serial", [](Index& s, const std::string&) { return s.txn_serial(); }, nb::arg("meta_key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("exists", &Index::exists, doc::exists, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("add", _simple_add_item<Index>, nb::arg("key"), nb::arg("value"))
        .def("delete", &Index::del, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("pop", &Index::pop, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("incr", &Index::incr, nb::arg("key"), nb::arg("delta") = 1,
             nb::arg("default_value") = 0,
             nb::call_guard<nb::gil_scoped_release>())
        .def("decr", &Index::decr, nb::arg("key"), nb::arg("delta") = 1,
             nb::arg("default_value") = 0,
             nb::call_guard<nb::gil_scoped_release>())
        .def("clear", &Index::clear, doc::clear, nb::call_guard<nb::gil_scoped_release>())
        .def("check", &Index::check, doc::check, nb::arg("fix") = false, nb::call_guard<nb::gil_scoped_release>())
        .def("size", &Index::size, doc::size, nb::call_guard<nb::gil_scoped_release>())
        .def("volume", &Index::volume, doc::volume, nb::call_guard<nb::gil_scoped_release>())
        .def("set_meta", &Index::set_meta, doc::set_meta, nb::arg("key"), nb::arg("value"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("get_meta", &Index::get_meta, doc::get_meta, nb::arg("key"), nb::call_guard<nb::gil_scoped_release>())
        .def("path", [](Index& idx) { return idx.path().string(); }, doc::path)
        .def("close", &Index::close, close_doc, nb::call_guard<nb::gil_scoped_release>())
        .def("begin_user_transaction", &Index::begin_user_transaction, nb::keep_alive<0, 1>(),
             nb::call_guard<nb::gil_scoped_release>());

    nb::class_<FanoutCache>(m, "FanoutCache")
        .def(
            "__init__",
            [](FanoutCache* self, const std::string& cache_path, std::size_t shard_count,
               std::size_t max_size, double timeout)
            {
                nb::gil_scoped_release release;
                new (self) FanoutCache(cache_path, shard_count, max_size,
                                       _timeout_ms(timeout));
            },
            "cache_path"_a = ".cache/", "shard_count"_a = 8, "max_size"_a = 0,
            "timeout"_a = 600.0)
        .def("count", &FanoutCache::count, doc::count, nb::call_guard<nb::gil_scoped_release>())
        .def("__len__", &FanoutCache::count, nb::call_guard<nb::gil_scoped_release>())
        .def("set", _set_item_impl<FanoutCache>, nb::arg("key"), nb::arg("value"),
             nb::arg("expire") = nb::none(), nb::arg("tag") = nb::none())
        .def(
            "__setitem__", [](FanoutCache& c, const std::string& key, nb::handle buffer)
            { _set_item_impl(c, key, buffer); }, nb::arg("key"), nb::arg("value"))
        .def("max_blob_size", &FanoutCache::file_size_threshold, doc::max_blob_size)
        .def("_set_max_blob_size", &FanoutCache::set_file_size_threshold, nb::arg("bytes"))
        .def("get", &FanoutCache::get, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_set_many", _set_many_impl<FanoutCache>, nb::arg("items"),
             nb::arg("expire") = nb::none(), nb::arg("tag") = nb::none())
        .def("_get_many", _get_many_impl<FanoutCache>, nb::arg("keys"))
        .def("__getitem__", &FanoutCache::get, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("keys", &FanoutCache::keys, nb::call_guard<nb::gil_scoped_release>())
        .def("iterkeys", &FanoutCache::iterkeys, nb::keep_alive<0, 1>(),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_edge_key", &FanoutCache::edge_key, nb::arg("last"), nb::call_guard<nb::gil_scoped_release>())
        .def("_txn_serial", &FanoutCache::txn_serial, nb::arg("meta_key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_get_with_meta", &FanoutCache::get_with_meta, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_pop_with_meta", &FanoutCache::pop_with_meta, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_overwrite_value", _overwrite_value_impl<FanoutCache>, nb::arg("key"), nb::arg("value"))
        .def("exists", &FanoutCache::exists, doc::exists, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("add", _add_item_impl<FanoutCache>, nb::arg("key"), nb::arg("value"),
             nb::arg("expire") = nb::none(), nb::arg("tag") = nb::none())
        .def("delete", &FanoutCache::del, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("pop", &FanoutCache::pop, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("touch", _touch_impl<FanoutCache>, nb::arg("key"), nb::arg("expire") = nb::none())
        .def("expire_and_tag", &FanoutCache::expire_and_tag, doc::expire_and_tag, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("expire", &FanoutCache::expire, nb::call_guard<nb::gil_scoped_release>())
        .def("evict", &FanoutCache::evict, nb::call_guard<nb::gil_scoped_release>())
        .def("evict_tag", &FanoutCache::evict_tag, doc::evict_tag, nb::arg("tag"), nb::call_guard<nb::gil_scoped_release>())
        .def("_keys_with_tag", &FanoutCache::keys_with_tag, nb::arg("tag"), nb::call_guard<nb::gil_scoped_release>())
        .def("incr", &FanoutCache::incr, nb::arg("key"), nb::arg("delta") = 1,
             nb::arg("default_value") = 0,
             nb::call_guard<nb::gil_scoped_release>())
        .def("decr", &FanoutCache::decr, nb::arg("key"), nb::arg("delta") = 1,
             nb::arg("default_value") = 0,
             nb::call_guard<nb::gil_scoped_release>())
        .def("clear", &FanoutCache::clear, doc::clear, nb::call_guard<nb::gil_scoped_release>())
        .def("check", &FanoutCache::check, doc::check, nb::arg("fix") = false, nb::call_guard<nb::gil_scoped_release>())
        .def("set_meta", &FanoutCache::set_meta, doc::set_meta, nb::arg("key"), nb::arg("value"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("get_meta", &FanoutCache::get_meta, doc::get_meta, nb::arg("key"), nb::call_guard<nb::gil_scoped_release>())
        .def("size", &FanoutCache::size, doc::size, nb::call_guard<nb::gil_scoped_release>())
        .def("volume", &FanoutCache::volume, doc::volume, nb::call_guard<nb::gil_scoped_release>())
        .def("shard_count", &FanoutCache::shard_count, doc::shard_count)
        .def("set_max_cache_size", &FanoutCache::set_max_cache_size, doc::set_max_cache_size, nb::arg("value"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("path", [](FanoutCache& c) { return c.path().string(); }, doc::path)
        .def("stats", [](FanoutCache& c) {
            auto s = [&] { nb::gil_scoped_release release; return c.stats(); }();
            nb::dict d;
            d["hits"] = s.hits;
            d["misses"] = s.misses;
            return d;
        }, doc::stats)
        .def("reset_stats", &FanoutCache::reset_stats, doc::reset_stats, nb::call_guard<nb::gil_scoped_release>())
        .def("close", &FanoutCache::close, close_doc, nb::call_guard<nb::gil_scoped_release>())
        .def("begin_user_transaction", &FanoutCache::begin_user_transaction, nb::arg("key"),
             nb::keep_alive<0, 1>(), nb::call_guard<nb::gil_scoped_release>());

    nb::class_<FanoutIndex>(m, "FanoutIndex")
        .def(nb::init<const std::string&, std::size_t>(),
             "path"_a = ".index/", "shard_count"_a = 8,
             nb::call_guard<nb::gil_scoped_release>())
        .def("count", &FanoutIndex::count, doc::count, nb::call_guard<nb::gil_scoped_release>())
        .def("__len__", &FanoutIndex::count, nb::call_guard<nb::gil_scoped_release>())
        .def("set", _simple_set_item<FanoutIndex>, nb::arg("key"), nb::arg("value"))
        .def("__setitem__", _simple_set_item<FanoutIndex>, nb::arg("key"), nb::arg("value"))
        .def("max_blob_size", &FanoutIndex::file_size_threshold, doc::max_blob_size)
        .def("_set_max_blob_size", &FanoutIndex::set_file_size_threshold, nb::arg("bytes"))
        .def("get", &FanoutIndex::get, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_set_many", [](FanoutIndex& s, nb::handle items) { _set_many_impl(s, items); }, nb::arg("items"))
        .def("_get_many", _get_many_impl<FanoutIndex>, nb::arg("keys"))
        .def("__getitem__", &FanoutIndex::get, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("keys", &FanoutIndex::keys, nb::call_guard<nb::gil_scoped_release>())
        .def("iterkeys", &FanoutIndex::iterkeys, nb::keep_alive<0, 1>(),
             nb::call_guard<nb::gil_scoped_release>())
        .def("_edge_key", &FanoutIndex::edge_key, nb::arg("last"), nb::call_guard<nb::gil_scoped_release>())
        .def("_txn_serial", &FanoutIndex::txn_serial, nb::arg("meta_key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("exists", &FanoutIndex::exists, doc::exists, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("add", _simple_add_item<FanoutIndex>, nb::arg("key"), nb::arg("value"))
        .def("delete", &FanoutIndex::del, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("pop", &FanoutIndex::pop, nb::arg("key"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("incr", &FanoutIndex::incr, nb::arg("key"), nb::arg("delta") = 1,
             nb::arg("default_value") = 0,
             nb::call_guard<nb::gil_scoped_release>())
        .def("decr", &FanoutIndex::decr, nb::arg("key"), nb::arg("delta") = 1,
             nb::arg("default_value") = 0,
             nb::call_guard<nb::gil_scoped_release>())
        .def("clear", &FanoutIndex::clear, doc::clear, nb::call_guard<nb::gil_scoped_release>())
        .def("check", &FanoutIndex::check, doc::check, nb::arg("fix") = false, nb::call_guard<nb::gil_scoped_release>())
        .def("size", &FanoutIndex::size, doc::size, nb::call_guard<nb::gil_scoped_release>())
        .def("volume", &FanoutIndex::volume, doc::volume, nb::call_guard<nb::gil_scoped_release>())
        .def("shard_count", &FanoutIndex::shard_count, doc::shard_count)
        .def("set_meta", &FanoutIndex::set_meta, doc::set_meta, nb::arg("key"), nb::arg("value"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("get_meta", &FanoutIndex::get_meta, doc::get_meta, nb::arg("key"), nb::call_guard<nb::gil_scoped_release>())
        .def("path", [](FanoutIndex& idx) { return idx.path().string(); }, doc::path)
        .def("close", &FanoutIndex::close, close_doc, nb::call_guard<nb::gil_scoped_release>())
        .def("begin_user_transaction", &FanoutIndex::begin_user_transaction, nb::arg("key"),
             nb::keep_alive<0, 1>(), nb::call_guard<nb::gil_scoped_release>());
}
