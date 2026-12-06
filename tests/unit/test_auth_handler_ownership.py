"""auth_handler runs in its own task, outside the effect lane and the reader.

The handler is user code: it may await the client (publish, subscribe,
disconnect), a message delivered by the same read, or an existing receipt.
None of these may deadlock. Its answer is sent only while the exchange still
waits for it.
"""

from __future__ import annotations

import asyncio

import pytest

from mqttium.api.async_client import AsyncClient
from mqttium.codec.buffer import IncrementalDecoder
from mqttium.codec.properties import encode_properties
from mqttium.enums import MQTTProtocolVersion, PacketType, QoS
from mqttium.errors import BrokerDisconnectError, ProtocolError
from mqttium.errors import MQTTError
from mqttium.packets import AuthPacket, PubAckPacket, PublishPacket, encode_frame
from mqttium.protocol.effects import EffectKind, EngineEffect
from mqttium.types import Properties
from tests.support import QueueTransport, transport_factory, wait_until

V5 = MQTTProtocolVersion.MQTTv5
METHOD = Properties({"authentication_method": "demo"})


def _auth(reason: int) -> bytes:
    return AuthPacket(reason_code=reason, properties=METHOD).encode(V5)


class _ReauthBroker(QueueTransport):
    """Accepts enhanced auth, acknowledges QoS 1 on request, records AUTH."""

    def __init__(self, *, auto_puback: bool = True) -> None:
        super().__init__()
        self.decoder = IncrementalDecoder()
        self.auto_puback = auto_puback
        self.client_auth: list[int] = []
        self.published: list[int] = []

    async def write(self, data: bytes | tuple[bytes, bytes]) -> None:
        wire = data if isinstance(data, bytes) else data[0] + data[1]
        self.decoder.feed(wire)
        for raw in self.decoder.drain_packets():
            if raw.packet_type is PacketType.CONNECT:
                body = b"\x00\x00" + encode_properties(METHOD, "CONNACK")
                self.push_rx(encode_frame(PacketType.CONNACK, 0, body))
            elif raw.packet_type is PacketType.AUTH:
                self.client_auth.append(raw.remaining[0])
            elif raw.packet_type is PacketType.PUBLISH:
                publish = PublishPacket.decode(raw.flags, raw.remaining, V5)
                if publish.mid is not None:
                    self.published.append(publish.mid)
                    if self.auto_puback:
                        self.push_rx(PubAckPacket(mid=publish.mid).encode(V5))

    async def write_many(self, parts: list[bytes]) -> None:
        await self.write(b"".join(parts))


@pytest.fixture(params=["normal", "eager"])
async def task_factory(request):
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    if request.param == "eager" and not hasattr(asyncio, "eager_task_factory"):
        pytest.skip("eager task factory requires Python 3.12+")
    if request.param == "eager":
        loop.set_task_factory(asyncio.eager_task_factory)
    try:
        yield
    finally:
        loop.set_task_factory(previous)


async def _client(handler, broker: _ReauthBroker, **kwargs) -> AsyncClient:
    client = AsyncClient(
        "auth-ownership",
        protocol=V5,
        connect_properties=METHOD,
        auth_handler=handler,
        auth_timeout=2.0,
        keepalive=0,
        **kwargs,
    )
    client._transport_factory = transport_factory(broker)
    await client.connect("fake")
    await client.auth()  # Re-authenticate (0x19)
    return client


async def test_handler_can_publish_and_answer_the_challenge() -> None:
    # #502: a client operation from the handler used to wait for the pump that
    # was running the handler.
    broker = _ReauthBroker()
    done = asyncio.Event()
    client: AsyncClient | None = None

    async def handler(packet: AuthPacket) -> AuthPacket:
        assert client is not None
        receipt = await client.publish("from/handler", b"x", qos=QoS.AT_LEAST_ONCE)
        await receipt.wait()
        done.set()
        return AuthPacket(reason_code=0x18, properties=METHOD)

    client = await _client(handler, broker)
    try:
        broker.push_rx(_auth(0x18))
        await asyncio.wait_for(done.wait(), 1)
        await wait_until(lambda: broker.client_auth == [0x19, 0x18])
    finally:
        await client.disconnect()


async def test_handler_can_disconnect() -> None:
    # #501: disconnect() from the handler used to deadlock pump and reader.
    broker = _ReauthBroker()
    client: AsyncClient | None = None
    returned = asyncio.Event()

    async def handler(packet: AuthPacket) -> None:
        assert client is not None
        await client.disconnect()
        returned.set()

    client = await _client(handler, broker)
    broker.push_rx(_auth(0x18))
    await asyncio.wait_for(returned.wait(), 1)
    assert not client.is_connected
    # Reader, effect flush, writer and the AUTH task itself all quiesce.
    await wait_until(lambda: not any(client._running_tasks().values()))


async def test_handler_can_wait_for_a_message_from_the_same_read() -> None:
    # #523: PUBLISH then AUTH in one read. The reader used to hold the earlier
    # message until the AUTH handler had finished.
    broker = _ReauthBroker()
    client: AsyncClient | None = None
    seen = asyncio.Event()

    async def handler(packet: AuthPacket) -> None:
        assert client is not None
        message = await anext(stream)
        assert message.topic == "before/auth"
        seen.set()

    client = await _client(handler, broker)
    stream = client.messages()
    try:
        publish = PublishPacket(
            topic="before/auth", payload=b"x", qos=QoS.AT_MOST_ONCE, retain=False, dup=False
        ).encode(V5)
        broker.push_rx(publish + _auth(0x18))
        await asyncio.wait_for(seen.wait(), 1)
    finally:
        await stream.aclose()
        await client.disconnect()


async def test_handler_can_wait_for_a_receipt_completed_by_the_same_read() -> None:
    # #527: AUTH then the PUBACK of an existing publication in one read.
    broker = _ReauthBroker(auto_puback=False)
    client: AsyncClient | None = None
    settled = asyncio.Event()
    receipt = None

    async def handler(packet: AuthPacket) -> None:
        assert receipt is not None
        await receipt.wait()
        settled.set()

    client = await _client(handler, broker)
    try:
        receipt = await client.publish("pending", b"x", qos=QoS.AT_LEAST_ONCE)
        await wait_until(lambda: broker.published != [])
        broker.push_rx(_auth(0x18) + PubAckPacket(mid=broker.published[0]).encode(V5))
        await asyncio.wait_for(settled.wait(), 1)
    finally:
        await client.disconnect()


async def test_stale_answer_after_broker_disconnect_keeps_the_broker_reason() -> None:
    # #528: AUTH then broker DISCONNECT in one read; the handler's answer is
    # stale and must not replace the broker's verdict.
    broker = _ReauthBroker()
    disconnects: list[BaseException | None] = []

    async def handler(packet: AuthPacket) -> AuthPacket:
        await asyncio.sleep(0)
        return AuthPacket(reason_code=0x18, properties=METHOD)

    client = await _client(handler, broker)
    client.on_disconnect = disconnects.append
    try:
        broker.push_rx(_auth(0x18) + encode_frame(PacketType.DISCONNECT, 0, b"\x8b\x00"))
        await wait_until(lambda: disconnects != [])
        for _ in range(10):
            await asyncio.sleep(0)
        assert isinstance(disconnects[0], BrokerDisconnectError)
        assert disconnects[0].reason_code == 0x8B
        assert broker.client_auth == [0x19]
    finally:
        await client.disconnect()


async def test_answer_to_auth_success_is_ignored() -> None:
    # #535: the broker ended the exchange with Success (0x00); a generic
    # handler answer is not a new Continue and must not break the connection.
    broker = _ReauthBroker()
    calls: list[int] = []

    async def handler(packet: AuthPacket) -> AuthPacket:
        calls.append(packet.reason_code)
        return AuthPacket(reason_code=0x18, properties=METHOD)

    client = await _client(handler, broker)
    try:
        broker.push_rx(_auth(0x00))
        await wait_until(lambda: calls == [0x00])
        for _ in range(10):
            await asyncio.sleep(0)
        assert client.is_connected
        assert broker.client_auth == [0x19]
    finally:
        await client.disconnect()


async def test_handler_never_starts_inside_a_protocol_critical_section(task_factory) -> None:
    # An eager task factory runs a new task synchronously until it suspends;
    # the handler must still start outside the engine and effect locks.
    del task_factory
    broker = _ReauthBroker()
    client: AsyncClient | None = None
    held: list[tuple[bool, bool]] = []

    def handler(packet: AuthPacket) -> AuthPacket:
        assert client is not None
        held.append((client._engine_lock.locked(), client._effect_pump.lock.locked()))
        return AuthPacket(reason_code=0x18, properties=METHOD)

    client = await _client(handler, broker)
    try:
        broker.push_rx(_auth(0x18))
        await wait_until(lambda: broker.client_auth == [0x19, 0x18])
        assert held == [(False, False)]
    finally:
        await client.disconnect()


async def test_invalid_handler_answer_ends_the_connection() -> None:
    # A handler error, including an answer the engine refuses, is the
    # connection's failure rather than a silently dropped exchange.
    broker = _ReauthBroker()
    disconnects: list[BaseException | None] = []

    def handler(packet: AuthPacket) -> AuthPacket:
        return AuthPacket(reason_code=0x00, properties=METHOD)  # a Server code

    client = await _client(handler, broker)
    client.on_disconnect = disconnects.append
    try:
        broker.push_rx(_auth(0x18))
        await wait_until(lambda: disconnects != [])
        assert isinstance(disconnects[0], ProtocolError)
        assert broker.client_auth == [0x19]
    finally:
        await client.disconnect()


async def test_challenge_from_a_retired_connection_is_not_handled() -> None:
    calls: list[AuthPacket] = []

    def handler(packet: AuthPacket) -> None:
        calls.append(packet)

    client = AsyncClient("auth-stale", protocol=V5, auth_handler=handler)
    exchange = client._auth_exchange
    exchange.hand_off(AuthPacket(reason_code=0x18), 1, client._connection_epoch - 1)
    assert exchange.task is not None
    await exchange.task
    assert calls == []


async def test_queued_auth_effect_is_handed_to_the_exchange() -> None:
    # AUTH is applied at collection; the queued branch stays total.
    handed: list[tuple[object, int]] = []
    client = AsyncClient("auth-queued", protocol=V5, auth_handler=lambda packet: None)
    client._auth_exchange.hand_off = lambda packet, token, epoch: handed.append((token, epoch))
    effect = EngineEffect(EffectKind.AUTH, AuthPacket(reason_code=0x18), exchange_token=7)
    await client._apply_effect(effect, nowait=True)
    assert handed == [(7, client._connection_epoch)]


class _ClosingBroker(_ReauthBroker):
    """Closes the socket on DISCONNECT, as brokers do, and may challenge
    during the CONNECT handshake instead of accepting at once."""

    def __init__(self, *, challenge_on_connect: bool = False) -> None:
        super().__init__()
        self.challenge_on_connect = challenge_on_connect

    async def write(self, data: bytes | tuple[bytes, bytes]) -> None:
        wire = data if isinstance(data, bytes) else data[0] + data[1]
        probe = IncrementalDecoder()
        probe.feed(wire)
        kinds = [raw.packet_type for raw in probe.drain_packets()]
        if self.challenge_on_connect and PacketType.CONNECT in kinds:
            self.push_rx(_auth(0x18))
            return
        await super().write(data)
        if PacketType.DISCONNECT in kinds:
            self.push_rx(b"")


@pytest.mark.parametrize("reconnect", [False, True])
async def test_handler_can_disconnect_when_the_broker_closes_on_disconnect(
    reconnect: bool,
) -> None:
    """The broker's close retires the reader before the forced close starts.
    The handler running the shutdown must not be cancelled by it."""
    from mqttium.protocol.reconnect import ReconnectPolicy

    broker = _ClosingBroker()
    client: AsyncClient | None = None
    outcome: list[str] = []
    finished = asyncio.Event()

    async def handler(packet: AuthPacket) -> None:
        assert client is not None
        try:
            await client.disconnect()
            outcome.append("returned")
        except BaseException as exc:
            outcome.append(type(exc).__name__)
            raise
        finally:
            finished.set()

    policy = ReconnectPolicy(initial_delay=0.01, max_delay=0.01) if reconnect else None
    client = await _client(handler, broker, reconnect=policy)
    broker.push_rx(_auth(0x18))
    await asyncio.wait_for(finished.wait(), 2)
    assert outcome == ["returned"]
    assert not client.is_connected
    await wait_until(lambda: not any(client._running_tasks().values()))


async def test_handler_can_disconnect_during_the_connect_handshake() -> None:
    """Challenged before CONNACK, the handler gives up the connection. The
    connecting task's own teardown must not cancel it."""
    broker = _ClosingBroker(challenge_on_connect=True)
    client: AsyncClient | None = None
    outcome: list[str] = []
    finished = asyncio.Event()

    async def handler(packet: AuthPacket) -> None:
        assert client is not None
        try:
            await client.disconnect()
            outcome.append("returned")
        except BaseException as exc:
            outcome.append(type(exc).__name__)
            raise
        finally:
            finished.set()

    client = AsyncClient(
        "auth-handshake",
        protocol=V5,
        connect_properties=METHOD,
        auth_handler=handler,
        auth_timeout=2.0,
        keepalive=0,
    )
    client._transport_factory = transport_factory(broker)
    with pytest.raises(MQTTError):
        await client.connect("fake", timeout=2.0)
    await asyncio.wait_for(finished.wait(), 2)
    assert outcome == ["returned"]
    assert not client.is_connected
    await wait_until(lambda: not any(client._running_tasks().values()))


class _HandshakeBroker(_ReauthBroker):
    """Closes on DISCONNECT; challenges once during CONNECT when asked to."""

    def __init__(self, *, challenge: bool) -> None:
        super().__init__()
        self.challenge = challenge

    async def write(self, data: bytes | tuple[bytes, bytes]) -> None:
        wire = data if isinstance(data, bytes) else data[0] + data[1]
        probe = IncrementalDecoder()
        probe.feed(wire)
        kinds = [raw.packet_type for raw in probe.drain_packets()]
        if self.challenge and PacketType.CONNECT in kinds:
            self.push_rx(_auth(0x18))
        elif self.challenge and PacketType.AUTH in kinds:
            body = b"\x00\x00" + encode_properties(METHOD, "CONNACK")
            self.push_rx(encode_frame(PacketType.CONNACK, 0, body))
        else:
            await super().write(data)
        if PacketType.DISCONNECT in kinds:
            self.push_rx(b"")


async def test_a_handler_inside_disconnect_does_not_block_the_next_handshake() -> None:
    """The handler is parked in ``disconnect()`` behind a ``connect()`` whose
    own handshake is challenged. A spared handler no longer serves the
    exchange: a fresh one answers, and neither call waits for the other."""
    from mqttium.protocol.reconnect import ReconnectPolicy

    brokers: list[_HandshakeBroker] = []
    client: AsyncClient | None = None
    events: list[str] = []
    connecting: list[asyncio.Task[object]] = []

    async def factory(host: str, port: int, *, ssl: object = None) -> _HandshakeBroker:
        broker = _HandshakeBroker(challenge=len(brokers) >= 2)
        brokers.append(broker)
        return broker

    async def handler(packet: AuthPacket) -> AuthPacket | None:
        assert client is not None
        if not connecting:
            # First call, on the automatically re-established connection:
            # disconnect() suspends on the reconnect supervisor, and the
            # connect() started here takes the lifecycle lock first.
            connecting.append(asyncio.create_task(client.connect("fake")))
            try:
                await client.disconnect()
                events.append("disconnect returned")
            except BaseException as exc:
                events.append(f"disconnect {type(exc).__name__}")
                raise
            return None
        events.append("second handler answered")
        return AuthPacket(reason_code=0x18, properties=METHOD)

    client = AsyncClient(
        "auth-three-actors",
        protocol=V5,
        connect_properties=METHOD,
        auth_handler=handler,
        auth_timeout=5.0,
        keepalive=0,
        connect_timeout=0.5,
        reconnect=ReconnectPolicy(initial_delay=0.01, max_delay=0.01, stable_after=30),
    )
    client._transport_factory = factory
    await client.connect("fake")
    try:
        brokers[0].push_rx(b"")
        await wait_until(lambda: len(brokers) == 2 and client.is_connected)
        assert client._running_tasks()["reconnect"]
        await client.auth()
        brokers[1].push_rx(_auth(0x18))
        await wait_until(lambda: bool(connecting))
        await asyncio.wait_for(connecting[0], 2)
        await wait_until(lambda: "disconnect returned" in events, timeout=2)
        assert events == ["second handler answered", "disconnect returned"]
        # disconnect() ran after the connect(): the client stays disconnected.
        await asyncio.sleep(0.1)
        assert not client.is_connected
        assert not any(client._running_tasks().values())
    finally:
        await asyncio.wait_for(client.disconnect(), 3)


async def test_a_detached_handler_stays_visible_until_it_ends() -> None:
    """A handler that keeps working after its own ``disconnect()`` is no
    longer the exchange's task, but it is still referenced and reported."""
    broker = _ClosingBroker()
    client: AsyncClient | None = None
    release = asyncio.Event()
    disconnected = asyncio.Event()

    async def handler(packet: AuthPacket) -> None:
        assert client is not None
        await client.disconnect()
        disconnected.set()
        await release.wait()

    client = await _client(handler, broker)
    broker.push_rx(_auth(0x18))
    await asyncio.wait_for(disconnected.wait(), 2)
    assert client._auth_exchange.task is None
    assert client._running_tasks()["auth"]
    release.set()
    await wait_until(lambda: not any(client._running_tasks().values()))


async def test_burst_of_server_challenges_ends_the_connection_with_protocol_error() -> None:
    # A broker that sends challenges faster than the handler answers them used
    # to grow the handler queue without bound. The second unanswered challenge
    # is out of sequence [MQTT-4.12.0-3]: the client sends DISCONNECT 0x82 and
    # never queues more than one challenge.
    class _Broker(_ReauthBroker):
        def __init__(self) -> None:
            super().__init__()
            self.disconnect_reasons: list[int] = []

        async def write(self, data: bytes | tuple[bytes, bytes]) -> None:
            wire = data if isinstance(data, bytes) else data[0] + data[1]
            if wire[:1] == b"\xe0":
                self.disconnect_reasons.append(wire[2] if len(wire) > 2 else 0)
                return
            await super().write(data)

    broker = _Broker()
    release = asyncio.Event()
    calls = 0
    disconnects: list[BaseException | None] = []

    async def handler(packet: AuthPacket) -> AuthPacket:
        nonlocal calls
        calls += 1
        await release.wait()
        return AuthPacket(reason_code=0x18, properties=METHOD)

    client = await _client(handler, broker)
    client.on_disconnect = disconnects.append
    exchange = client._auth_exchange
    depths: list[int] = []
    hand_off = exchange.hand_off

    def recording_hand_off(packet: AuthPacket, challenge: object, epoch: int) -> None:
        hand_off(packet, challenge, epoch)
        depths.append(len(exchange.pending))

    exchange.hand_off = recording_hand_off  # type: ignore[method-assign]
    try:
        broker.push_rx(_auth(0x18) * 50)
        await wait_until(lambda: disconnects != [])
        assert isinstance(disconnects[0], ProtocolError)
        assert broker.disconnect_reasons == [0x82]
        assert depths == [1]
        assert calls <= 1
        assert not exchange.pending
        assert broker.client_auth == [0x19]
    finally:
        release.set()
        await client.disconnect()
