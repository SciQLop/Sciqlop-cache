#pragma once

// Buffer codecs of the pickle-oob value format. Plain C++ on spans, so the
// bindings can run all of it with the GIL released.

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#ifdef SCIQLOP_CACHE_WITH_BLOSC2
#include "blosc2_runtime.hpp"
#include <blosc2.h>
#endif

// Codec ids are persisted in pickle-oob values: never reuse one, only add.
enum class BufferCodec : int
{
    raw = 0,
    // A sequence of blosc2 chunks (each header records its sizes), so values
    // over blosc2's 2 GB chunk limit work and no extra framing is needed.
    blosc2 = 1,
};

inline constexpr bool blosc2_available =
#ifdef SCIQLOP_CACHE_WITH_BLOSC2
    true;
#else
    false;
#endif

#ifdef SCIQLOP_CACHE_WITH_BLOSC2

namespace oob_blosc2
{

// Largest blosc2 chunk we write (blosc2's own limit is 2 GB). Each chunk is
// split into blocks that blosc2 spreads over its threads.
inline constexpr std::size_t max_chunk = std::size_t { 256 } << 20;
// Each piece of a buffer is compressed, or not, on its own (issue #44). On the
// benchmark datasets, 1 and 4 MiB pieces stored up to 20 % more (more of them
// just miss the ratio) and were no faster.
inline constexpr std::size_t piece_size = std::size_t { 16 } << 20;
// Pieces at least twice this size are first tested on two samples, so one that
// won't compress (noisy floats) costs ~12 us, not a full pass.
inline constexpr std::size_t sample_size = std::size_t { 64 } << 10;

// Pieces hold whole items, so shuffle sees aligned records.
inline std::size_t whole_items(std::size_t nbytes, int typesize)
{
    return nbytes - nbytes % static_cast<std::size_t>(typesize);
}

// blosc2 gives each decompression thread a fixed range of blocks, so the
// call waits for its slowest thread: under load, a preempted pool worker
// made a 0.5 MB decode take 0.7 ms instead of 0.02 ms. One thread per
// 2 MiB keeps small chunks on the calling thread; big ones use every core.
// With less, threads also wait for each other on the first write to a 2 MiB
// huge page: 16 threads per 16 MiB chunk decoded 100 MB 1.4x slower than 8.
inline constexpr std::size_t decompression_bytes_per_thread = std::size_t { 2 } << 20;

inline int decompression_threads(std::size_t nbytes)
{
    auto wanted = std::max<std::size_t>(1, nbytes / decompression_bytes_per_thread);
    return static_cast<int>(std::min<std::size_t>(
        { wanted, blosc2_runtime::thread_count(), std::size_t { INT16_MAX } }));
}

struct DecompressionCtx
{
    int threads;
    blosc2_context* ctx;
    explicit DecompressionCtx(int nthreads) : threads(nthreads)
    {
        blosc2_dparams params = BLOSC2_DPARAMS_DEFAULTS;
        params.nthreads = static_cast<int16_t>(nthreads);
        ctx = blosc2_create_dctx(params);
        if (!ctx)
            throw std::runtime_error("blosc2: could not create a decompression context");
    }
    DecompressionCtx(const DecompressionCtx&) = delete;
    DecompressionCtx& operator=(const DecompressionCtx&) = delete;
    ~DecompressionCtx() { blosc2_free_ctx(ctx); }
};

// Compresses `src` into `dst`; returns the size written, 0 if it does not fit.
inline std::size_t compress_into(blosc2_context* ctx, std::span<const char> src, std::span<char> dst)
{
    int n = blosc2_compress_ctx(ctx, src.data(), static_cast<int32_t>(src.size()), dst.data(),
                                static_cast<int32_t>(dst.size()));
    return n > 0 ? static_cast<std::size_t>(n) : 0;
}

// Header of a blosc2 chunk that stores `nbytes` bytes as they are, right after
// it. blosc2 writes it for an empty source; only the sizes are missing.
// Writing it apart from the data saves copying the data.
inline std::vector<char> stored_chunk_header(std::size_t nbytes)
{
    static const auto empty_chunk = []
    {
        std::array<char, BLOSC_EXTENDED_HEADER_LENGTH> header {};
        blosc2_cparams params = BLOSC2_CPARAMS_DEFAULTS;
        params.typesize = 1;
        params.clevel = 0;
        blosc2_context* ctx = blosc2_create_cctx(params);
        const bool ok = ctx && compress_into(ctx, {}, header) == header.size();
        blosc2_free_ctx(ctx);
        if (!ok)
            throw std::runtime_error("blosc2: could not write a chunk header");
        return header;
    }();
    std::vector<char> header(empty_chunk.begin(), empty_chunk.end());
    auto put = [&](int at, std::size_t value)
    {
        for (int i = 0; i < 4; ++i)
            header[at + i] = static_cast<char>(value >> (8 * i));
    };
    put(BLOSC2_CHUNK_NBYTES, nbytes);
    put(BLOSC2_CHUNK_BLOCKSIZE, std::min(nbytes, std::size_t { 1 } << 20));
    put(BLOSC2_CHUNK_CBYTES, nbytes + header.size());
    return header;
}

} // namespace oob_blosc2

// Part of a stored buffer: `bytes`, then `source`, a part of the original
// buffer that is stored as it is.
struct StoredPart
{
    std::vector<char> bytes;
    std::span<const char> source {};
};

// Compresses each piece of `src` that this makes at least `min_ratio` times
// smaller and leaves the others as they are. Nothing if no piece compresses.
// `typesize` is the array item size, used by the shuffle filter.
[[nodiscard]] inline std::optional<std::vector<StoredPart>> blosc2_compress(
    std::span<const char> src, int typesize, double min_ratio)
{
    using namespace oob_blosc2;
    if (src.empty() || typesize < 1 || typesize > BLOSC_MAX_TYPESIZE
        || src.size() % static_cast<std::size_t>(typesize) != 0)
        return std::nullopt;
    blosc2_runtime::CompressionLease ctx(typesize);
    // One piece's output, reused; left uninitialised.
    const auto room = std::min(src.size(), piece_size) + BLOSC2_MAX_OVERHEAD;
    std::unique_ptr<char[]> scratch(new char[room]);
    auto compress = [&](std::span<const char> piece) -> std::span<const char>
    {
        auto budget = static_cast<std::size_t>(std::min<double>(room, piece.size() / min_ratio));
        if (budget < BLOSC2_MAX_OVERHEAD)
            return {};
        return { scratch.get(), compress_into(ctx.get(), piece, { scratch.get(), budget }) };
    };
    auto sample_compresses = [&](std::span<const char> piece, std::size_t at)
    {
        return !compress(piece.subspan(whole_items(at, typesize), whole_items(sample_size, typesize))).empty();
    };
    // The start alone misleads: a table's columns follow each other, so a piece
    // often starts with the end of the previous column.
    auto worth_trying = [&](std::span<const char> piece)
    {
        return piece.size() < 2 * sample_size || sample_compresses(piece, 0)
            || sample_compresses(piece, piece.size() / 2);
    };

    std::vector<StoredPart> parts;
    bool compressed_any = false;
    const auto step = whole_items(piece_size, typesize);
    for (std::size_t at = 0; at < src.size(); at += step)
    {
        auto piece = src.subspan(at, std::min(step, src.size() - at));
        auto compressed = worth_trying(piece) ? compress(piece) : std::span<const char> {};
        if (!compressed.empty())
        {
            parts.push_back({ { compressed.begin(), compressed.end() } });
            compressed_any = true;
        }
        else if (!parts.empty() && !parts.back().source.empty()
                 && parts.back().source.size() + piece.size() <= max_chunk)
            parts.back().source = { parts.back().source.data(),
                                    parts.back().source.size() + piece.size() };
        else
            parts.push_back({ {}, piece });
    }
    if (!compressed_any)
        return std::nullopt;
    for (auto& part : parts)
        if (!part.source.empty())
            part.bytes = stored_chunk_header(part.source.size());
    return parts;
}

inline std::optional<std::string> _check_blosc2(std::span<const char> stored, std::size_t dst_size)
{
    std::size_t filled = 0;
    while (!stored.empty())
    {
        if (stored.size() < BLOSC_MIN_HEADER_LENGTH)
            return "truncated blosc2 chunk header";
        int32_t nbytes = 0, cbytes = 0, blocksize = 0;
        if (blosc2_cbuffer_sizes(stored.data(), &nbytes, &cbytes, &blocksize) < 0 || cbytes <= 0
            || nbytes < 0)
            return "invalid blosc2 chunk header";
        if (static_cast<std::size_t>(cbytes) > stored.size())
            return "blosc2 chunk runs past the stored buffer";
        if (static_cast<std::size_t>(nbytes) > dst_size - filled)
            return "blosc2 chunks hold more bytes than the buffer";
        filled += static_cast<std::size_t>(nbytes);
        stored = stored.subspan(static_cast<std::size_t>(cbytes));
    }
    if (filled != dst_size)
        return "blosc2 chunks hold fewer bytes than the buffer";
    return std::nullopt;
}

inline std::optional<std::string> _decode_blosc2(std::span<const char> stored, std::span<char> dst)
{
    std::optional<oob_blosc2::DecompressionCtx> ctx;
    while (!stored.empty())
    {
        int32_t nbytes = 0, cbytes = 0, blocksize = 0;
        blosc2_cbuffer_sizes(stored.data(), &nbytes, &cbytes, &blocksize);
        const auto threads = oob_blosc2::decompression_threads(static_cast<std::size_t>(nbytes));
        if (!ctx || ctx->threads != threads)
            ctx.emplace(threads);
        int n = blosc2_decompress_ctx(ctx->ctx, stored.data(), cbytes, dst.data(), nbytes);
        if (n != nbytes)
            return "blosc2 could not decompress a chunk";
        dst = dst.subspan(static_cast<std::size_t>(nbytes));
        stored = stored.subspan(static_cast<std::size_t>(cbytes));
    }
    return std::nullopt;
}

#endif // SCIQLOP_CACHE_WITH_BLOSC2

// Returns an error message, or nothing if `stored` can fill `dst_size` bytes.
inline std::optional<std::string> check_stored_buffer(
    BufferCodec codec, std::span<const char> stored, std::size_t dst_size)
{
    switch (codec)
    {
        case BufferCodec::raw:
            if (stored.size() != dst_size)
                return "raw buffer size mismatch";
            return std::nullopt;
        case BufferCodec::blosc2:
#ifdef SCIQLOP_CACHE_WITH_BLOSC2
            return _check_blosc2(stored, dst_size);
#else
            return "this pysciqlop_cache build has no blosc2 support";
#endif
    }
    return "codec " + std::to_string(static_cast<int>(codec))
        + " is not supported by this pysciqlop_cache version";
}

// Fills `dst` from `stored`; only for inputs that passed check_stored_buffer.
inline std::optional<std::string> decode_buffer(
    BufferCodec codec, std::span<const char> stored, std::span<char> dst)
{
    switch (codec)
    {
        case BufferCodec::raw:
            std::memcpy(dst.data(), stored.data(), stored.size());
            return std::nullopt;
        case BufferCodec::blosc2:
#ifdef SCIQLOP_CACHE_WITH_BLOSC2
            return _decode_blosc2(stored, dst);
#else
            break;
#endif
    }
    return "unsupported codec";
}
