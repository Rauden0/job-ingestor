import gzip
import zlib
from dataclasses import dataclass

from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.result import Err, Ok, Result

GZIP = "gzip"
COMPRESS_FROM_BYTES = 1024
# The `jobs` exchange is shared with JobMatcher, so a body is not trusted to inflate sensibly.
MAX_DECODED_BYTES = 20 * 1024 * 1024
_GZIP_WBITS = 16 + zlib.MAX_WBITS


@dataclass(frozen=True, slots=True)
class EncodedBody:
    body: bytes
    encoding: str | None


def encode_body(body: bytes, threshold: int = COMPRESS_FROM_BYTES) -> EncodedBody:
    if len(body) < threshold:
        return EncodedBody(body, None)
    return EncodedBody(gzip.compress(body, compresslevel=6, mtime=0), GZIP)


def decode_body(
    body: bytes, encoding: str | None, max_bytes: int = MAX_DECODED_BYTES
) -> Result[bytes, ParseFailed]:
    if encoding in (None, "", "identity"):
        return Ok(body)
    if encoding != GZIP:
        return Err(ParseFailed("amqp", f"unsupported content encoding {encoding}"))
    return _gunzip(body, max_bytes)


def _gunzip(body: bytes, max_bytes: int) -> Result[bytes, ParseFailed]:
    inflater = zlib.decompressobj(_GZIP_WBITS)
    try:
        decoded = inflater.decompress(body, max_bytes + 1)
    except zlib.error as exc:
        return Err(ParseFailed("amqp", str(exc)))
    if len(decoded) > max_bytes:
        return Err(ParseFailed("amqp", f"gzip body larger than {max_bytes} bytes"))
    if not inflater.eof:
        return Err(ParseFailed("amqp", "truncated gzip body"))
    return Ok(decoded)
