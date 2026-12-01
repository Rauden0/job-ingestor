import zlib
from dataclasses import dataclass

from job_ingestor.domain.result import Err, Ok, Result

ACCEPTED_ENCODINGS = frozenset({"gzip", "deflate"})
_ALIASES = {"x-gzip": "gzip"}
_GZIP_WBITS = zlib.MAX_WBITS | 16
_GZIP_MAGIC = b"\x1f\x8b"
# The most input zlib gets in one call: it copies what follows the end of a member, so this
# bounds the cost of a body made of many tiny members.
_SLICE_BYTES = 4096
_ZLIB_OR_RAW_PROBE = 2


@dataclass(frozen=True, slots=True)
class TooLarge:
    limit: int


@dataclass(frozen=True, slots=True)
class Undecodable:
    reason: str


type InflateError = TooLarge | Undecodable


class BoundedInflater:
    """Decodes a response body chunk by chunk without ever producing more than `limit` bytes.
    httpx's own decoders inflate a whole chunk at once, and stack one decoder per listed
    encoding, so `gzip, gzip` turns a few hundred bytes into hundreds of megabytes before any
    size check runs. Here zlib gets `max_length` and only one encoding layer is accepted.
    A gzip body may be several members back to back (RFC 1952), so all of them are decoded;
    anything else after the end of the stream is ignored."""

    def __init__(self, encoding: str | None, limit: int) -> None:
        self._encoding = encoding
        self._limit = limit
        self._size = 0
        self._inflater: zlib._Decompress | None = None
        self._pending = b""
        self._fed = False
        self._ended = False

    @classmethod
    def for_header(cls, header: str, limit: int) -> Result["BoundedInflater", Undecodable]:
        layers = [_ALIASES.get(e, e) for e in _split(header) if e != "identity"]
        if len(layers) > 1:
            return Err(Undecodable(f"stacked content-encoding {header!r} is not accepted"))
        if layers and layers[0] not in ACCEPTED_ENCODINGS:
            return Err(Undecodable(f"content-encoding {layers[0]!r} is not accepted"))
        return Ok(cls(layers[0] if layers else None, limit))

    def feed(self, chunk: bytes) -> Result[bytes, InflateError]:
        if self._encoding is None:
            return self._count(chunk)
        try:
            return self._inflate(chunk)
        except zlib.error as exc:
            return Err(Undecodable(f"cannot decode {self._encoding} body: {exc}"))

    def finish(self) -> Result[bytes, InflateError]:
        if self._encoding is None:
            return Ok(b"")
        try:
            tail = self._inflate(b"", final=True)
        except zlib.error as exc:
            return Err(Undecodable(f"cannot decode {self._encoding} body: {exc}"))
        if tail and self._inflater is not None and self._fed and not self._inflater.eof:
            return Err(Undecodable(f"{self._encoding} body is truncated"))
        return tail

    def _inflate(self, chunk: bytes, final: bool = False) -> Result[bytes, InflateError]:
        data, self._pending = self._pending + chunk, b""
        self._fed = self._fed or bool(data)
        inflater = self._inflater or self._start(data, final)
        if inflater is None:
            self._pending = data
            return Ok(b"")
        return self._drain(inflater, memoryview(data), final)

    def _drain(
        self, inflater: "zlib._Decompress", data: memoryview, final: bool
    ) -> Result[bytes, InflateError]:
        pieces: list[bytes] = []
        position = 0
        while position < len(data) and not self._ended:
            if inflater.eof:
                head = bytes(data[position : position + len(_GZIP_MAGIC)])
                if self._encoding == "gzip" and len(head) < len(_GZIP_MAGIC) and not final:
                    self._pending = head
                    break
                if self._encoding != "gzip" or head != _GZIP_MAGIC:
                    self._ended = True
                    break
                inflater = self._inflater = zlib.decompressobj(_GZIP_WBITS)
            part = data[position : position + _SLICE_BYTES]
            piece = self._count(inflater.decompress(part, self._limit - self._size + 1))
            if not piece:
                return piece
            pieces.append(piece.value)
            position += len(part) - (len(inflater.unused_data) if inflater.eof else 0)
        if final:
            rest = self._count(inflater.flush())
            if not rest:
                return rest
            pieces.append(rest.value)
        return Ok(b"".join(pieces))

    def _start(self, head: bytes, final: bool) -> "zlib._Decompress | None":
        if self._encoding == "gzip":
            self._inflater = zlib.decompressobj(_GZIP_WBITS)
            return self._inflater
        if len(head) < _ZLIB_OR_RAW_PROBE and not final:
            return None
        wbits = zlib.MAX_WBITS if _has_zlib_header(head) else -zlib.MAX_WBITS
        self._inflater = zlib.decompressobj(wbits)
        return self._inflater

    def _count(self, out: bytes) -> Result[bytes, InflateError]:
        self._size += len(out)
        if self._size > self._limit:
            return Err(TooLarge(self._limit))
        return Ok(out)


def _split(header: str) -> list[str]:
    return [part.strip().lower() for part in header.split(",") if part.strip()]


def _has_zlib_header(data: bytes) -> bool:
    """`deflate` is meant to be zlib-wrapped, but some servers send raw deflate."""
    return len(data) >= 2 and data[0] & 0x0F == 8 and (data[0] << 8 | data[1]) % 31 == 0
