
import struct
import pytest
from protocol import (
    BACKOFF_BASE, BACKOFF_MAX, HEADER_FORMAT, HEADER_SIZE, MAX_MESSAGE_SIZE, 
    MAX_PAYLOAD_SIZE, PING, PONG, PROTOCOL_VERSION, EncodingError, FrameDecoder,
    InvalidMessageError, MessageTooLargeError, PartialMessageError,
    ProtocolVersionMismatchError, UnknownCommandError, backoff_delay,
    decode_payload, encode_frame, is_error, make_error, make_ping, make_pong,
    parse_header, parse_payload, raise_if_error, split_frames, validate_message,
    validate_request, validate_response,
 )

def test_make_ping_pong():
    assert make_ping() == PING
    assert make_pong() == PONG

def test_frame_roundtrip():
    raw = encode_frame("client:1", "server:9001", PING, timestamp =123.5)
    frames, tail = split_frames(raw)
    assert tail == b""
    assert len(frames) == 1
    env = frames[0].envelope
    assert (env.sender, env.reciever, env.message) == ("client:1", "server:9001", PING)
    assert env.timestamp == pytest.approx(123.5)

def test_split_two_frames():
    data = (encode_frame("client:1", "server:9001", PING, timestamp=1.0) +
            encode_frame("server:9001", "client:1", PONG, timestamp=2.0))
    frames, tail = split_frames(data)
    assert tail == b""
    assert [f.envelope.message for f in frames] == [PING, PONG]

def test_split_partial_tail():
    full = encode_frame("client:1", "server:9001", PING, timestamp=1.0)
    frames,tail = split_frames(full[:-3])
    assert frames ==[]

def test_header_wrong_size():
    with pytest.raises(PartialMessageError):
        parse_header(b"\x01")

def test_header_version_mismatch():
    bad = struct.pack(HEADER_FORMAT, PROTOCOL_VERSION + 1, 4)
    with pytest.raises(ProtocolVersionMismatchError):
        parse_header(bad)

def test_header_zero_length():
    bad  = struct.pack(HEADER_FORMAT, PROTOCOL_VERSION,0)
    with pytest.raises(InvalidMessageError):
        parse_header(bad)

def test_header_too_large():
    bad  =struct.pack(HEADER_FORMAT, PROTOCOL_VERSION, MAX_PAYLOAD_SIZE + 1)
    with pytest.raises(MessageTooLargeError):
        parse_header(bad)

def test_parse_payload_wrong_field_count():
    with pytest.raises(InvalidMessageError):
        parse_payload("only|three|fields")

def test_decode_payload_bad_utf8():
    with pytest.raises(EncodingError):
        decode_payload(b"\xff\xfe\x00bad")

def test_validate_message_too_large():
    with pytest.raises(MessageTooLargeError):
        validate_message("x" * (MAX_MESSAGE_SIZE + 1))

def test_validate_message_unknown():
    with pytest.raises(InvalidMessageError):
        validate_message("hello")
def test_validate_request_only_ping():
    assert validate_request(PING)
    with pytest.raises(UnknownCommandError):
        validate_request("hello")

def test_validate_response_pong_ok():
    assert validate_response(PONG)

def test_validate_response_error_raises():
    with pytest.raises(UnknownCommandError):
        validate_response(make_error("unknown_command", "bad"))












