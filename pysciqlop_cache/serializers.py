from __future__ import annotations

import ast
import io
import pickle
import struct
import sys
from typing import Any, Iterable, Protocol, runtime_checkable

from ._pysciqlop_cache import compress_buffer, decode_buffers

__all__ = ["Serializer", "PickleSerializer", "MsgspecSerializer", "PickleOOBSerializer"]


@runtime_checkable
class Serializer(Protocol):
    name: str

    def dumps(self, value: Any) -> bytes: ...
    def loads(self, data: bytes | memoryview) -> Any: ...


class PickleSerializer:
    name = "pickle"

    def __init__(self, protocol: int = pickle.HIGHEST_PROTOCOL):
        self._protocol = protocol

    def dumps(self, value: Any) -> bytes:
        return pickle.dumps(value, self._protocol)

    def loads(self, data: bytes | memoryview) -> Any:
        return pickle.loads(data)


# Ext type codes for msgspec
_EXT_NUMPY = 1
_EXT_OBJECT = 2


def _dtype_text(np: Any, dtype: Any) -> str:
    return str(dtype) if dtype.fields is None else repr(np.lib.format.dtype_to_descr(dtype))


def _dtype_from_text(np: Any, text: str) -> Any:
    if text.startswith("["):  # a structured dtype: its field list
        return np.lib.format.descr_to_dtype(ast.literal_eval(text))
    return np.dtype(text)


def _encode_numpy(obj: Any) -> Any:
    """msgspec form of a numpy array or scalar, or None if ``obj`` is neither."""
    try:
        import numpy as np
    except ImportError:
        return None
    import msgspec.msgpack

    if isinstance(obj, np.ndarray):
        if obj.dtype.hasobject or obj.dtype.kind == "T":  # tobytes() would store pointers
            raise TypeError(f"Cannot serialize an array of dtype {obj.dtype}: its items are Python objects")
        order = "F" if obj.flags["F_CONTIGUOUS"] else "C"
        header = msgspec.msgpack.encode({
            "dtype": _dtype_text(np, obj.dtype),
            "shape": list(obj.shape),
            "order": order,
        })
        header_len = len(header).to_bytes(4, "little")
        return msgspec.msgpack.Ext(_EXT_NUMPY, header_len + header + obj.tobytes(order=order))
    if isinstance(obj, np.integer):
        return int(obj)
    if isinstance(obj, np.floating):
        return float(obj)
    if isinstance(obj, np.bool_):
        return bool(obj)
    return None


def _decode_numpy(data: memoryview) -> Any:
    import msgspec.msgpack
    import numpy as np

    header_len = int.from_bytes(data[:4], "little")
    header = msgspec.msgpack.decode(data[4:4 + header_len])
    buf = bytearray(data[4 + header_len:])  # not bytes: the array must be writable
    return np.frombuffer(buf, dtype=_dtype_from_text(np, header["dtype"])).reshape(
        header["shape"], order=header.get("order", "C")
    )


def _type_path(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


class MsgspecSerializer:
    """msgpack: plain data, numpy arrays, and objects of the classes in ``types``.

    An object is stored as its class name plus its ``__dict__``. Reading only builds
    classes listed in ``types`` or added with :meth:`register`, and never imports
    anything: building a class named by stored data is a deserialization hole (the
    jsonpickle CVE-2020-22083 kind).

    Args:
        types: Classes whose instances may be stored. Same as calling :meth:`register`
            on each. List the same classes each time the cache is opened.
    """

    name = "msgspec"

    def __init__(self, types: Iterable[type] = ()):
        self._types = {}
        self._encoder = self._decoder = None
        for cls in types:
            self.register(cls)

    def register(self, cls: type) -> type:
        """Allow instances of ``cls`` to be stored and read back.

        Returns ``cls``, so it also works as a class decorator.
        """
        if not isinstance(cls, type):
            raise TypeError(f"register() takes a class, got {cls!r}")
        self._types[_type_path(cls)] = cls
        return cls

    def dumps(self, value: Any) -> bytes:
        if self._encoder is None:
            self._make_codec()
        return self._encoder.encode(value)

    def loads(self, data: bytes | memoryview) -> Any:
        if self._decoder is None:
            self._make_codec()
        return self._decoder.decode(data)

    def _make_codec(self):
        # One Encoder/Decoder per serializer: msgspec.msgpack.decode() with a hook
        # cost 0.40 us for a small value, Decoder.decode() 0.15 us. Both are
        # thread-safe since msgspec 0.16. Built lazily: msgspec is optional.
        import msgspec.msgpack
        self._encoder = msgspec.msgpack.Encoder(enc_hook=self._enc_hook)
        self._decoder = msgspec.msgpack.Decoder(ext_hook=self._ext_hook)

    def _enc_hook(self, obj: Any) -> Any:
        import msgspec.msgpack

        encoded = _encode_numpy(obj)
        if encoded is not None:
            return encoded
        if not hasattr(obj, "__dict__"):
            raise TypeError(f"Cannot serialize {type(obj)}")
        path = _type_path(type(obj))
        if self._types.get(path) is not type(obj):
            raise TypeError(f"Cannot serialize {type(obj)}: add its class with MsgspecSerializer(types=[...]) or register()")
        return msgspec.msgpack.Ext(
            _EXT_OBJECT,
            msgspec.msgpack.encode({"__type__": path, "__data__": obj.__dict__}, enc_hook=self._enc_hook),
        )

    def _ext_hook(self, code: int, data: memoryview) -> Any:
        import msgspec.msgpack

        if code == _EXT_NUMPY:
            return _decode_numpy(data)
        if code == _EXT_OBJECT:
            info = msgspec.msgpack.decode(data, type=dict, ext_hook=self._ext_hook)
            cls = self._types.get(info["__type__"])
            if cls is None:
                raise ValueError(f"Refusing to build {info['__type__']!r}: "
                                 "its class is not registered in this MsgspecSerializer")
            obj = cls.__new__(cls)
            for k, v in info["__data__"].items():
                setattr(obj, k, v)
            return obj
        raise ValueError(f"Unknown ext type code: {code}")


def _datetime_from_int64(ints: Any, dtype: Any) -> Any:
    return ints.view(dtype)


def _has_gaps(array: Any) -> bool:
    return not (array.flags.c_contiguous or array.flags.f_contiguous)


def _packed(array: Any) -> Any:
    # Not order="K": with swapped axes its result is neither C nor F contiguous.
    order = "F" if abs(array.strides[0]) < abs(array.strides[-1]) else "C"
    return array.copy(order=order)


class _OOBPickler(pickle.Pickler):
    # numpy only exports contiguous arrays of plain numeric dtypes as PickleBuffer;
    # the others would silently fall back in-band (full copies under the GIL, and
    # no compression): datetime64, timedelta64, and some columns of a table.

    # An attribute, not a constructor argument: PyPy 8.0's Pickler refuses unknown ones.
    min_buffer = 0

    def reducer_override(self, obj: Any) -> Any:
        np = sys.modules.get("numpy")
        if np is None or type(obj) is not np.ndarray:
            return NotImplemented
        if obj.dtype.kind in "mM":
            return _datetime_from_int64, (obj.view("i8"), obj.dtype)
        if obj.nbytes >= self.min_buffer and not obj.dtype.hasobject and _has_gaps(obj):
            return _packed(obj).__reduce_ex__(5)
        return NotImplemented


_CODEC_RAW = 0  # codec ids are persisted: never reuse one, only add
_CODEC_BLOSC2 = 1
_PREAMBLE = struct.Struct("<IQ")  # buffer count, header size
_ENTRY = struct.Struct("<BQQ")  # codec, stored size, raw size


class PickleOOBSerializer:
    """Pickle protocol 5 with the array buffers stored out-of-band.

    Layout: MAGIC | u32 count | u64 header size | count x (u8 codec, u64 stored
    size, u64 raw size) | header pickle | buffers. With `compress` (default),
    each 16 MiB piece of a buffer is tried with blosc2 (lz4 + shuffle, all cores)
    and kept compressed only if that makes it `min_ratio` times smaller: time axes
    shrink ~15x, noisy float values stay raw after a cheap sample test. Reads
    decode any buffer whatever `compress` is set to. Writes hand the header and the
    array buffers to the store as separate chunks, and loads fill fresh numpy
    arrays in C++, both with the GIL released; plain pickle copies the arrays
    inside _pickle, with the GIL held. Values without buffers are written as
    plain pickle, and plain pickle entries still load, so a "pickle" cache can
    switch to this serializer in place.
    Same trust model as PickleSerializer: only load caches you wrote.
    See https://peps.python.org/pep-0574/
    """

    name = "pickle-oob"
    MAGIC = b"\x00SQCOOB1"
    # Below this a buffer stays in-band: copying it holds the GIL for less than
    # ~10 us, and the per-buffer bookkeeping would cost more than it saves.
    MIN_OOB_BUFFER = 64 * 1024
    # Smaller buffers are not worth trying to compress: a failed attempt
    # costs ~9 us, 5 % of storing 64 KiB, and saves little disk anyway.
    MIN_COMPRESS_BUFFER = 256 * 1024

    def __init__(self, compress: bool = True, min_ratio: float = 2.0):
        self.compress = compress
        self.min_ratio = min_ratio

    def _stored(self, buffer: pickle.PickleBuffer) -> tuple[int, list[Any], int]:
        raw = buffer.raw()
        if self.compress and raw.nbytes >= self.MIN_COMPRESS_BUFFER:
            parts = compress_buffer(raw, memoryview(buffer).itemsize, self.min_ratio)
            if parts is not None:
                # PyPy's raw() keeps the item format, but the parts are in bytes.
                as_bytes = raw.cast("B")
                return _CODEC_BLOSC2, [as_bytes[slice(*p)] if isinstance(p, tuple) else p for p in parts], raw.nbytes
        return _CODEC_RAW, [raw], raw.nbytes

    def dumps_chunks(self, value: Any) -> bytes | list[Any]:
        """bytes, or a list of buffers whose concatenation is dumps(value)."""
        buffers: list[pickle.PickleBuffer] = []

        def keep_in_band(buffer: pickle.PickleBuffer) -> bool:
            if buffer.raw().nbytes < self.MIN_OOB_BUFFER:
                return True
            buffers.append(buffer)
            return False

        out = io.BytesIO()
        pickler = _OOBPickler(out, protocol=5, buffer_callback=keep_in_band)
        pickler.min_buffer = self.MIN_OOB_BUFFER
        pickler.dump(value)
        header = out.getvalue()
        if not buffers:
            return header
        stored = [self._stored(b) for b in buffers]
        entries = b"".join(_ENTRY.pack(codec, sum(memoryview(p).nbytes for p in parts), size)
                           for codec, parts, size in stored)
        prefix = b"".join([self.MAGIC, _PREAMBLE.pack(len(stored), len(header)), entries, header])
        return [prefix, *(part for _, parts, _ in stored for part in parts)]

    def dumps(self, value: Any) -> bytes:
        chunks = self.dumps_chunks(value)
        return chunks if isinstance(chunks, bytes) else b"".join(chunks)

    def loads(self, data: bytes | memoryview) -> Any:
        if data[0] != self.MAGIC[0]:
            return pickle.loads(data)
        view = memoryview(data)
        if view[: len(self.MAGIC)] != self.MAGIC:
            raise pickle.UnpicklingError("unknown pickle-oob header")
        try:
            header, buffers = self._decode(view)
        except (ValueError, struct.error) as e:
            raise pickle.UnpicklingError(f"cannot load pickle-oob value: {e}") from e
        return pickle.loads(header, buffers=buffers)

    def _decode(self, view: memoryview) -> tuple[memoryview, list[Any]]:
        count, header_size = _PREAMBLE.unpack_from(view, len(self.MAGIC))
        entries_at = len(self.MAGIC) + _PREAMBLE.size
        header_at = entries_at + count * _ENTRY.size
        offset = header_at + header_size
        if offset > len(view):
            raise ValueError("pickle-oob header runs past the stored value")
        header = view[header_at:offset]
        jobs = []
        for codec, stored_size, raw_size in _ENTRY.iter_unpack(view[entries_at:header_at]):
            jobs.append((codec, offset, stored_size, raw_size))
            offset += stored_size
        return header, decode_buffers(view, jobs, _empty_bytes)


def _empty_bytes(size: int) -> Any:
    import numpy as np

    return np.empty(size, np.uint8)


_SERIALIZERS: dict[str, type[PickleSerializer | MsgspecSerializer | PickleOOBSerializer]] = {
    "pickle": PickleSerializer,
    "msgspec": MsgspecSerializer,
    "pickle-oob": PickleOOBSerializer,
}

# stored -> requested switches allowed on an existing cache: the requested
# serializer must read every entry the stored one wrote.
SERIALIZER_UPGRADES = frozenset({("pickle", "pickle-oob")})


def get_serializer_by_name(name: str) -> Serializer:
    cls = _SERIALIZERS.get(name)
    if cls is None:
        raise ValueError(f"Unknown serializer: {name!r}. Available: {list(_SERIALIZERS)}")
    return cls()
