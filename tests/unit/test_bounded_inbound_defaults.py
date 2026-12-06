"""AsyncClient bounds inbound packets and retained inbound QoS bytes by default.

The packet limit defaults to 16 MiB on both protocols and the inbound byte
quota to the engine's 64 MiB; ``None`` is the explicit opt-out for each. The
quota is larger than the packet limit, so one maximal message always fits.
"""

from __future__ import annotations

import pytest

from mqttium.api import AsyncClient
from mqttium.codec.buffer import (
    DEFAULT_MAX_PACKET_SIZE,
    PROTOCOL_MAX_PACKET_SIZE,
    IncrementalDecoder,
)
from mqttium.enums import ConnectionState, MQTTProtocolVersion, QoS
from mqttium.packets import PublishPacket, encode_disconnect
from mqttium.protocol.config import DEFAULT_MAX_INBOUND_INFLIGHT_BYTES, EngineConfig
from mqttium.protocol.effects import EffectKind
from mqttium.protocol.engine import ProtocolEngine

V311 = MQTTProtocolVersion.MQTTv311
V5 = MQTTProtocolVersion.MQTTv5
MIB = 1024 * 1024


def _feed(engine: ProtocolEngine, wire: bytes) -> list:
    decoder = IncrementalDecoder(max_packet_size=PROTOCOL_MAX_PACKET_SIZE)
    decoder.feed(wire)
    raw = decoder.next_packet()
    assert raw is not None
    engine.handle_raw(raw)
    return engine.take_effects()


def _connected(protocol: MQTTProtocolVersion, **config: object) -> ProtocolEngine:
    engine = ProtocolEngine(EngineConfig(client_id="bounded", protocol=protocol, **config))  # type: ignore[arg-type]
    engine.state = ConnectionState.CONNECTED
    return engine


def _qos2(payload: bytes, protocol: MQTTProtocolVersion) -> bytes:
    return PublishPacket(
        topic="t", payload=payload, qos=QoS.EXACTLY_ONCE, retain=False, dup=False, mid=1
    ).encode(protocol)


def test_default_values_are_the_shared_constants() -> None:
    assert DEFAULT_MAX_PACKET_SIZE == 16 * MIB
    assert DEFAULT_MAX_INBOUND_INFLIGHT_BYTES == 64 * MIB
    assert EngineConfig().max_inbound_inflight_bytes == DEFAULT_MAX_INBOUND_INFLIGHT_BYTES
    # One message at the default packet limit fits the default quota.
    assert DEFAULT_MAX_PACKET_SIZE <= DEFAULT_MAX_INBOUND_INFLIGHT_BYTES


@pytest.mark.parametrize("protocol", [V311, V5])
def test_client_defaults_bound_packets_and_inbound_bytes(protocol: MQTTProtocolVersion) -> None:
    client = AsyncClient("defaults", protocol=protocol)

    assert client._engine.config.maximum_packet_size == DEFAULT_MAX_PACKET_SIZE
    assert client._decoder.max_packet_size == DEFAULT_MAX_PACKET_SIZE
    assert client._engine.config.max_inbound_inflight_bytes == DEFAULT_MAX_INBOUND_INFLIGHT_BYTES


@pytest.mark.parametrize(
    ("protocol", "decoder_limit"),
    [(V311, PROTOCOL_MAX_PACKET_SIZE), (V5, DEFAULT_MAX_PACKET_SIZE)],
)
def test_none_restores_the_previous_limits(
    protocol: MQTTProtocolVersion, decoder_limit: int
) -> None:
    client = AsyncClient(
        "opt-out",
        protocol=protocol,
        maximum_packet_size=None,
        max_inbound_inflight_bytes=None,
    )

    # MQTT 3.1.1 accepts the protocol maximum; MQTT 5 keeps advertising 16 MiB.
    assert client._decoder.max_packet_size == decoder_limit
    assert client._engine.config.max_inbound_inflight_bytes is None


@pytest.mark.parametrize("protocol", [V311, V5])
def test_explicit_values_are_honoured(protocol: MQTTProtocolVersion) -> None:
    client = AsyncClient(
        "explicit",
        protocol=protocol,
        maximum_packet_size=128 * MIB,
        max_inbound_inflight_bytes=256 * MIB,
    )

    assert client._decoder.max_packet_size == 128 * MIB
    assert client._engine.config.max_inbound_inflight_bytes == 256 * MIB


@pytest.mark.parametrize("protocol", [V311, V5])
def test_a_maximal_packet_fits_the_default_byte_quota(protocol: MQTTProtocolVersion) -> None:
    engine = _connected(protocol)
    overhead = len(_qos2(b"", protocol)) + 3  # the length field grows to four bytes
    wire = _qos2(b"x" * (DEFAULT_MAX_PACKET_SIZE - overhead), protocol)
    assert len(wire) == DEFAULT_MAX_PACKET_SIZE

    effects = _feed(engine, wire)

    assert engine.state is ConnectionState.CONNECTED
    assert not any(e.kind is EffectKind.PROTOCOL_ERROR for e in effects)
    assert 0 < engine.inbound.stats().inflight_bytes <= DEFAULT_MAX_PACKET_SIZE


def test_one_message_above_the_byte_quota_is_refused_with_quota_exceeded() -> None:
    # A caller that raises maximum_packet_size above max_inbound_inflight_bytes
    # gets this outcome for every larger retained message, even with nothing
    # else pending.
    engine = _connected(V5, max_inbound_inflight_bytes=1000)

    effects = _feed(engine, _qos2(b"x" * 1000, V5))

    assert engine.state is ConnectionState.DISCONNECTED
    assert engine.inbound.stats().inflight_bytes == 0
    assert any(e.kind is EffectKind.SEND and e.data == encode_disconnect(0x97, V5) for e in effects)
    assert not any(e.kind is EffectKind.MESSAGE for e in effects)
