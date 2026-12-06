"""A SUBACK or UNSUBACK body costs nothing per code before its request accepts it.

The reason-code body is sized by the broker. It is validated in place and
compared with the pending request's filter count; only then is the tuple the
public API exposes built, so an unsolicited or oversized acknowledgement cannot
cost a Python object (or call) per body byte.
"""

from __future__ import annotations

import tracemalloc

import pytest

from mqttium.codec.buffer import RawPacket
from mqttium.enums import ConnectionState, MQTTProtocolVersion, PacketType
from mqttium.errors import MalformedPacketError, ProtocolError
from mqttium.packets import SubAckPacket, UnsubAckPacket, encode_frame
from mqttium.codec.buffer import IncrementalDecoder
from mqttium.protocol.config import EngineConfig
from mqttium.protocol.effects import EffectKind
from mqttium.protocol.engine import ProtocolEngine

V311 = MQTTProtocolVersion.MQTTv311
V5 = MQTTProtocolVersion.MQTTv5
LARGE = 4 * 1024 * 1024
# Far below one pointer per code (8 * LARGE): what the engine itself may use.
BUDGET = 256 * 1024


def _connected(protocol: MQTTProtocolVersion) -> ProtocolEngine:
    engine = ProtocolEngine(EngineConfig(client_id="ack-bounds", protocol=protocol))
    engine.begin_connect()
    decoder = IncrementalDecoder()
    connack = b"\x00\x00\x00" if protocol is V5 else b"\x00\x00"
    decoder.feed(encode_frame(PacketType.CONNACK, 0, connack))
    raw = decoder.next_packet()
    assert raw is not None
    engine.handle_raw(raw)
    engine.take_effects()
    assert engine.state is ConnectionState.CONNECTED
    return engine


def _body(protocol: MQTTProtocolVersion, mid: int, codes: bytes) -> bytes:
    properties = b"\x00" if protocol is V5 else b""
    return mid.to_bytes(2, "big") + properties + codes


def _handle_traced(engine: ProtocolEngine, raw: RawPacket) -> tuple[Exception | None, int]:
    tracemalloc.start()
    try:
        error = engine.handle_raw(raw)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return error, peak


@pytest.mark.parametrize(
    ("protocol", "packet_type"),
    [(V311, PacketType.SUBACK), (V5, PacketType.SUBACK), (V5, PacketType.UNSUBACK)],
)
def test_unsolicited_large_ack_is_refused_without_per_code_allocation(
    protocol: MQTTProtocolVersion, packet_type: PacketType
) -> None:
    engine = _connected(protocol)
    raw = RawPacket(packet_type, 0, _body(protocol, 7, bytes(LARGE)))

    error, peak = _handle_traced(engine, raw)

    assert isinstance(error, ProtocolError)
    assert str(error) == f"{packet_type.name} for unknown mid 7"
    assert peak < BUDGET


@pytest.mark.parametrize(
    ("protocol", "packet_type"),
    [(V311, PacketType.SUBACK), (V5, PacketType.SUBACK), (V5, PacketType.UNSUBACK)],
)
def test_ack_longer_than_its_request_is_refused_before_materialisation(
    protocol: MQTTProtocolVersion, packet_type: PacketType
) -> None:
    engine = _connected(protocol)
    if packet_type is PacketType.SUBACK:
        mid = engine.queue_subscribe(["one", "two"])
    else:
        mid = engine.queue_unsubscribe(["one", "two"])
    engine.take_effects()
    raw = RawPacket(packet_type, 0, _body(protocol, mid, bytes(LARGE)))

    error, peak = _handle_traced(engine, raw)

    assert isinstance(error, ProtocolError)
    assert str(error) == f"{packet_type.name} for mid {mid} has {LARGE} reason codes; expected 2"
    assert peak < BUDGET
    effects = engine.take_effects()
    assert not any(e.kind in (EffectKind.SUBACK, EffectKind.UNSUBACK) for e in effects)
    assert mid in engine._pending_sub_requests


@pytest.mark.parametrize("protocol", [V311, V5])
def test_invalid_code_is_still_malformed_before_the_request_is_matched(
    protocol: MQTTProtocolVersion,
) -> None:
    # The first invalid code is reported, even past the first scan chunk and
    # for a mid nothing is waiting for: the outcome is the one a per-code
    # check produced.
    engine = _connected(protocol)
    codes = bytes(100_000) + b"\x05\x00\x03"
    error = engine.handle_raw(RawPacket(PacketType.SUBACK, 0, _body(protocol, 9, codes)))

    assert isinstance(error, MalformedPacketError)
    assert str(error) == "SUBACK contains invalid reason code 0x05"


def test_unsuback_invalid_code_is_malformed() -> None:
    with pytest.raises(MalformedPacketError, match="UNSUBACK contains invalid reason code 0x01"):
        UnsubAckPacket.decode(b"\x00\x01\x00\x00\x11\x01\x80", V5)


@pytest.mark.parametrize("protocol", [V311, V5])
def test_matching_suback_still_delivers_a_tuple_of_codes(protocol: MQTTProtocolVersion) -> None:
    engine = _connected(protocol)
    mid = engine.queue_subscribe(["one", "two", "three"])
    engine.take_effects()

    error = engine.handle_raw(
        RawPacket(PacketType.SUBACK, 0, _body(protocol, mid, b"\x00\x01\x80"))
    )

    assert error is None
    [suback] = [e.data for e in engine.take_effects() if e.kind is EffectKind.SUBACK]
    assert isinstance(suback, SubAckPacket)
    assert suback.reason_codes == (0, 1, 0x80)
    assert type(suback.reason_codes) is tuple
    assert all(type(code) is int for code in suback.reason_codes)
    assert mid not in engine._pending_sub_requests


@pytest.mark.parametrize(
    ("protocol", "after_mid", "codes"),
    [(V311, b"", ()), (V5, b"\x00\x00\x11", (0, 0x11))],
)
def test_matching_unsuback_keeps_its_public_shape(
    protocol: MQTTProtocolVersion, after_mid: bytes, codes: tuple[int, ...]
) -> None:
    engine = _connected(protocol)
    mid = engine.queue_unsubscribe(["one", "two"])
    engine.take_effects()

    body = mid.to_bytes(2, "big") + after_mid
    error = engine.handle_raw(RawPacket(PacketType.UNSUBACK, 0, body))

    assert error is None
    [unsuback] = [e.data for e in engine.take_effects() if e.kind is EffectKind.UNSUBACK]
    assert isinstance(unsuback, UnsubAckPacket)
    assert unsuback.reason_codes == codes
    assert type(unsuback.reason_codes) is tuple
