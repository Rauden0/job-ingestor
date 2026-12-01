import gzip

from job_ingestor.domain.result import Err, Ok
from job_ingestor.infrastructure.rabbitmq.compression import (
    GZIP,
    MAX_DECODED_BYTES,
    decode_body,
    encode_body,
)
from job_ingestor.infrastructure.rabbitmq.messages import OutgoingMessage
from job_ingestor.infrastructure.rabbitmq.publisher import amqp_message

LARGE = b'{"description_html": "' + b"<p>python developer</p>" * 200 + b'"}'


def test_small_bodies_stay_plain() -> None:
    assert encode_body(b"{}").encoding is None


def test_large_bodies_are_gzipped_and_round_trip() -> None:
    encoded = encode_body(LARGE)
    assert encoded.encoding == GZIP
    assert len(encoded.body) < len(LARGE) / 5
    assert decode_body(encoded.body, encoded.encoding) == Ok(LARGE)


def test_decode_rejects_unknown_encoding_and_corrupt_gzip() -> None:
    assert not decode_body(b"x", "br")
    assert not decode_body(b"not gzip", GZIP)


def test_amqp_message_sets_content_encoding() -> None:
    message = amqp_message(OutgoingMessage("job.discovered", LARGE))
    assert message.content_encoding == GZIP
    assert gzip.decompress(message.body) == LARGE


def test_decode_refuses_a_gzip_bomb_without_inflating_it() -> None:
    bomb = gzip.compress(b"\0" * (MAX_DECODED_BYTES + 1))
    decoded = decode_body(bomb, GZIP)
    assert isinstance(decoded, Err)
    assert "larger than" in decoded.error.reason


def test_decode_accepts_a_body_of_exactly_the_limit() -> None:
    body = b"a" * MAX_DECODED_BYTES
    assert decode_body(gzip.compress(body), GZIP) == Ok(body)


def test_decode_rejects_truncated_gzip() -> None:
    assert not decode_body(gzip.compress(LARGE)[:-12], GZIP)
