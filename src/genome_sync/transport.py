"""Bounded, single-frame results transport for controls and payloads."""

import sys

from .storage import Refused, require

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd


def decode_frame(source, limit):
    """Yield at most the pinned logical bytes, allowing one byte to detect overflow."""
    # Bound the decoder workspace independently of the activated output size.
    decoder = zstd.ZstdDecompressor(options={zstd.DecompressionParameter.window_log_max: 25})
    remaining = limit
    data = source.read(1 << 20)
    # The library also accepts a skippable metadata frame as an empty file.
    require(data.startswith(b"\x28\xb5\x2f\xfd"), "not a valid zstd stream (missing frame header)")
    try:
        while True:
            chunk = decoder.decompress(data, max_length=min(1 << 20, remaining + 1))
            remaining -= len(chunk)
            require(remaining >= 0, f"transport decode exceeds the activated logical size limit of {limit} bytes")
            if chunk:
                yield chunk
            if decoder.eof:
                break
            data = b""
            if decoder.needs_input:
                data = source.read(1 << 20)
                require(data, "not a valid zstd stream (truncated)")
    except zstd.ZstdError as error:
        raise Refused(f"not a valid zstd stream ({error})") from error
    require(not decoder.unused_data and not source.read(1), "trailing data after zstd frame")
