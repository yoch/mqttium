"""Synchronous MQTT protocol engine.

No asyncio, no sockets, no user callbacks. Feed packets / commands in, collect
effects out. This is the correctness core that AsyncClient adapts.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, KeysView
from typing import Any

from mqttium.codec.buffer import RawPacket
from mqttium.codec.packet_validation import validate_raw_packet
from mqttium.enums import (
    ConnectionState,
    MQTTProtocolVersion,
    PacketType,
    QoS,
)
from mqttium.packets import (
    AuthPacket,
    ConnAckPacket,
    ConnectPacket,
    SubAckPacket,
    SubscribeOptions,
    Subscription,
    UnsubAckPacket,
)
from mqttium.packets._bindings import CodecBindings, bind_codec
from mqttium.persistence.memory import (
    InflightStore,
    MemoryInflightStore,
)
from mqttium.protocol.config import EngineConfig
from mqttium.protocol.effects import (
    DisconnectInfo,
    EffectKind,
    EngineEffect,
    PublishFailure as PublishFailure,
    PublishHandle,
)
from mqttium.protocol.flow_control import FlowControl
from mqttium.protocol.inbound import InboundSession
from mqttium.protocol.negotiated import NegotiatedSettings
from mqttium.protocol.outbound import OutboundSession
from mqttium.protocol.packet_ids import PacketIdPool
from mqttium.topics import validate_publish_topic, validate_subscribe_filter
from mqttium.transport.writes import WriteItem, item_size
from mqttium.types import Message, Properties
from mqttium.errors import (
    MalformedPacketError,
    MQTTError,
    MandatoryResponseTooLargeError,
    NotConnectedError,
    PacketTooLargeError,
    ProtocolError,
    SessionReplayError,
)

# Encoder for an allocated identifier, expected ACK type and ACK entry count.
SubscriptionRequest = tuple[Callable[[int], WriteItem], PacketType, int]


# MQTT 5 Table 3-11: 0x00 (Success) is sent by the Server only.
_CLIENT_AUTH_REASON_CODES = frozenset({0x18, 0x19})
# Packets whose handling writes the inflight store whatever the session holds.
_STORE_WRITING_PACKETS = frozenset(
    {
        PacketType.CONNACK,
        PacketType.PUBACK,
        PacketType.PUBREC,
        PacketType.PUBREL,
        PacketType.PUBCOMP,
    }
)


class ProtocolEngine:
    """Pure MQTT session/QoS state machine."""

    def __init__(
        self,
        config: EngineConfig | None = None,
        store: InflightStore | None = None,
    ) -> None:
        self.config = config or EngineConfig()
        self.store = store or MemoryInflightStore()
        self.state = ConnectionState.NEW
        self.session_present = False
        self.negotiated = NegotiatedSettings()
        self._effects: list[EngineEffect] = []
        # Specialized codecs are bound once; handlers and sessions never branch
        # on protocol per packet.
        self.codec: CodecBindings = bind_codec(self.config.protocol)
        # Each direction owns its protocol state; the engine keeps connection
        # state, packet dispatch and the one ordered effect stream.
        self.outbound = OutboundSession(self)
        self.inbound = InboundSession(self)
        # After a durable session is established, next CONNECT uses Clean Start 0.
        self._prefer_session_resume = False
        # A broker-assigned MQTT 5 ClientID identifies the same Session as an
        # application-supplied one. Retain it for reconnects owned by this
        # engine; persistence stores deliberately contain QoS state, not
        # connection credentials/identity.
        self._session_client_id = self.config.client_id or None
        self._sent_client_id = self.config.client_id
        self._sent_clean_start = False
        self._sent_session_expiry_interval: int | None = None
        self._sent_maximum_packet_size = self.config.maximum_packet_size
        self._sent_request_problem_information = 1
        self._sent_request_response_information = 0
        self._auth_method: str | None = None
        # True only between a Client Re-authenticate AUTH (0x19) and the
        # Server's terminal AUTH Success (0x00). Initial enhanced authentication
        # is represented by CONNECTING and completes with CONNACK instead.
        self._reauth_in_progress = False
        # Server AUTH challenges (0x18) are numbered. A handler's response is
        # sent only while the exchange still waits on that challenge; one that
        # arrives after Success, a new challenge or teardown is dropped.
        self._auth_challenges = 0
        self._auth_response_due: int | None = None
        # What a state accepts and what handles it are one table, so `handle_raw`
        # resolves both in a single lookup and adding a packet type is one edit.
        # Anything absent is refused — PINGREQ included.
        self._handlers_by_state = {
            ConnectionState.CONNECTING: {
                PacketType.CONNACK: self._on_connack,
                PacketType.AUTH: self._on_auth,
            },
            ConnectionState.CONNECTED: {
                PacketType.PUBLISH: self.inbound.handle_publish,
                PacketType.PUBACK: self.outbound.on_puback,
                PacketType.PUBREC: self.outbound.on_pubrec,
                PacketType.PUBREL: self.inbound.on_pubrel,
                PacketType.PUBCOMP: self.outbound.on_pubcomp,
                PacketType.SUBACK: self._on_suback,
                PacketType.UNSUBACK: self._on_unsuback,
                PacketType.PINGRESP: self._on_pingresp,
                PacketType.DISCONNECT: self._on_disconnect,
                PacketType.AUTH: self._on_auth,
            },
        }
        # Hydrate packet ids + offline queue from a durable store (restart).
        self.outbound.hydrate()
        # In-flight SUBSCRIBE/UNSUBSCRIBE by MID (never collides with PUBLISH).
        # The exact request shape is kept so an acknowledgement cannot complete
        # a request merely because it happens to reuse the same packet
        # identifier.
        self._pending_sub_requests: dict[int, tuple[PacketType, int]] = {}

    def take_effects(self) -> list[EngineEffect]:
        """Take pending effects; the ownership-transfer boundary.

        Taking the batch also releases the Receive Maximum slots and packet
        identifiers held by the auto-PUBACKs and PUBCOMPs in that batch (see
        ``InboundSession.release_pending_acks``; the read loop stops
        ingress on ``_autoack_handoff_required``). The two operations are
        intentionally atomic, not separable primitives.
        """
        effects = self._effects
        self._effects = []
        # Handing the complete effect batch to the runtime is the first
        # boundary at which an auto-PUBACK can make progress toward the
        # transport. Release the Receive Maximum slots held for this batch.
        # `_autoack_handoff_required` is only ever set alongside a non-empty
        # mid set, so an empty set means there is nothing to release.
        inbound = self.inbound
        if inbound._pending_auto_qos1_mids or inbound._pending_pubcomps:
            inbound.release_pending_acks()
        return effects

    @property
    def has_pending_effects(self) -> bool:
        return bool(self._effects)

    # --- outbound facade ---------------------------------------------------
    # The session owns this state. These views keep the engine's public surface
    # (and the tests, benchmarks and fuzzer that use it) exactly as it was when
    # these were plain attributes — including assignment, which tests use to
    # inject instrumented pools.

    @property
    def packet_ids(self) -> PacketIdPool:
        return self.outbound.packet_ids

    @packet_ids.setter
    def packet_ids(self, pool: PacketIdPool) -> None:
        self.outbound.packet_ids = pool

    @property
    def flow(self) -> FlowControl:
        return self.outbound.flow

    @property
    def unacknowledged_messages(self) -> int:
        return self.outbound.unacknowledged_messages

    @property
    def unacknowledged_bytes(self) -> int:
        return self.outbound.unacknowledged_bytes

    # --- inbound facade ----------------------------------------------------
    # Preserve the diagnostic/test surface that pre-dates InboundSession while
    # keeping the state itself under one owner.

    @property
    def _pending_sub_mids(self) -> KeysView[int]:
        """Read-only view of the in-flight SUBSCRIBE/UNSUBSCRIBE identifiers.

        `_pending_sub_requests` is the one source of truth; this keeps the
        diagnostic surface used by tests and the fuzzer.
        """
        return self._pending_sub_requests.keys()

    def _emit(
        self,
        kind: EffectKind,
        data: Any = None,
        *,
        requires_delivery_mark: bool = False,
        decoded_property_wire_size: int | None = None,
        exchange_token: object | None = None,
    ) -> None:
        self._effects.append(
            EngineEffect(
                kind, data, requires_delivery_mark, decoded_property_wire_size, exchange_token
            )
        )

    def _send(self, packet: WriteItem) -> None:
        self._emit(EffectKind.SEND, packet)

    def _send_ack(self, packet: bytes) -> None:
        """Emit a success ACK without making the writer rediscover its type."""
        self._emit(EffectKind.SEND_ACK, packet)

    def _client_id_for_connect(self, clean_start: bool) -> str:
        client_id = self.config.client_id
        if self._prefer_session_resume and not client_id and self._session_client_id:
            client_id = self._session_client_id
        if (
            self.config.protocol == MQTTProtocolVersion.MQTTv5
            and not client_id
            and not clean_start
            and (
                self.outbound.has_client_session_state() or self.inbound.has_client_session_state()
            )
        ):
            raise ProtocolError(
                "Cannot resume persisted MQTT 5 session with an empty ClientID; "
                "configure a stable non-empty client_id for process-restart recovery"
            )
        return client_id

    def begin_connect(self) -> bytes:
        if self.state in (
            ConnectionState.CONNECTED,
            ConnectionState.CONNECTING,
            ConnectionState.DISCONNECTING,
        ):
            # DISCONNECTING included: the final DISCONNECT is still draining to
            # the transport, so a CONNECT now would race the teardown and flip
            # the state machine to CONNECTING under a closing connection.
            raise ProtocolError("Already connected, connecting or disconnecting")

        clean_start = self.config.clean_start
        if self._prefer_session_resume:
            clean_start = False
        client_id = self._client_id_for_connect(clean_start)
        configured_auth_method = None
        if self.config.connect_properties is not None:
            configured_auth_method = self.config.connect_properties.get("authentication_method")
        if (
            self.config.protocol == MQTTProtocolVersion.MQTTv311
            and self.config.password is not None
            and self.config.username is None
        ):
            # [MQTT-3.1.2-22]: under MQTT 3.1.1, if the User Name Flag is 0 the
            # Password Flag MUST be 0. MQTT 5 lifted the restriction, so this is
            # deliberately version-specific rather than a general rule.
            raise ProtocolError(
                "MQTT 3.1.1 does not allow a password without a username "
                "[MQTT-3.1.2-22]; connect with MQTT 5 or supply a username"
            )
        if self.config.accept_auth:
            if not configured_auth_method:
                raise ProtocolError(
                    "auth_handler requires authentication_method in CONNECT properties"
                )
        if (
            self.config.protocol == MQTTProtocolVersion.MQTTv311
            and not client_id
            and not clean_start
        ):
            # [MQTT-3.1.3-7]: a zero-byte ClientId requires CleanSession 1. The
            # broker is required to answer 0x02 (Identifier rejected) and close
            # ([MQTT-3.1.3-8]), so this connection cannot succeed — failing here
            # says why instead of surfacing a bare rejection. MQTT 5 allows the
            # combination and assigns an identifier, hence the version check.
            # `clean_start` is the effective value: a resumed session forces it
            # to 0, which is exactly when this would otherwise slip through.
            raise ProtocolError(
                "MQTT 3.1.1 requires clean_start=True with an empty client_id "
                "[MQTT-3.1.3-7]; set a client_id or connect with MQTT 5"
            )

        connect_props = self.config.connect_properties
        if self.config.protocol == MQTTProtocolVersion.MQTTv5:
            values = dict(connect_props.values) if connect_props else {}
            values["receive_maximum"] = self.config.max_inbound_inflight
            if self.config.maximum_packet_size is not None:
                values["maximum_packet_size"] = self.config.maximum_packet_size
            if self.config.topic_alias_maximum:
                values["topic_alias_maximum"] = self.config.topic_alias_maximum
            connect_props = Properties(values)

        will = self.config.will
        if will is not None:
            validate_publish_topic(will.topic)
        packet = ConnectPacket(
            client_id=client_id,
            clean_start=clean_start,
            keepalive=self.config.keepalive,
            username=self.config.username,
            password=self.config.password,
            will_topic=will.topic if will else None,
            will_payload=will.payload if will else b"",
            will_qos=will.qos if will else QoS.AT_MOST_ONCE,
            will_retain=will.retain if will else False,
            will_properties=self.config.will_properties,
            protocol=self.config.protocol,
            properties=connect_props,
        )
        wire = packet.encode()

        sent_receive_maximum = self.config.max_inbound_inflight
        sent_topic_alias_maximum = self.config.topic_alias_maximum
        sent_maximum_packet_size = self.config.maximum_packet_size
        if self.config.protocol == MQTTProtocolVersion.MQTTv5:
            assert connect_props is not None
            sent_receive_maximum = int(connect_props.get("receive_maximum", 65535))
            sent_topic_alias_maximum = int(connect_props.get("topic_alias_maximum", 0))
            configured_packet_size = connect_props.get("maximum_packet_size")
            sent_maximum_packet_size = (
                None if configured_packet_size is None else int(configured_packet_size)
            )

        # Commit connection state only after every validation and the encoding
        # have succeeded. A synchronous configuration error must leave the
        # engine reusable rather than stranded in CONNECTING.
        self._auth_method = (
            str(configured_auth_method) if configured_auth_method is not None else None
        )
        self._reauth_in_progress = False
        self._auth_response_due = None
        self._sent_client_id = client_id
        self._sent_clean_start = clean_start
        self._sent_session_expiry_interval = (
            connect_props.get("session_expiry_interval") if connect_props is not None else None
        )
        self._sent_maximum_packet_size = sent_maximum_packet_size
        request_problem_information = (
            connect_props.get("request_problem_information") if connect_props is not None else None
        )
        self._sent_request_problem_information = (
            1 if request_problem_information is None else int(request_problem_information)
        )
        request_response_information = (
            connect_props.get("request_response_information") if connect_props is not None else None
        )
        self._sent_request_response_information = (
            0 if request_response_information is None else int(request_response_information)
        )
        self.state = ConnectionState.CONNECTING
        self.outbound.start_connection()
        self.inbound.start_connection(
            receive_maximum=sent_receive_maximum,
            topic_alias_maximum=sent_topic_alias_maximum,
        )
        # Negotiated capabilities are connection-scoped. Queued messages are
        # validated against the new values only after the next CONNACK.
        self.negotiated = NegotiatedSettings()
        return wire

    def queue_publish(
        self,
        topic: str,
        payload: bytes = b"",
        *,
        qos: QoS | int = QoS.AT_MOST_ONCE,
        retain: bool = False,
        properties: Properties | None = None,
    ) -> PublishHandle:
        """Internal facade over `engine.outbound.queue_publish`.

        AsyncClient calls the session directly: this is the hottest path in the
        library and the forwarder was a Python frame per publish. The
        DISCONNECTING guard now lives in the session, so both entry points
        enforce it.
        """
        return self.outbound.queue_publish(
            topic, payload, qos=qos, retain=retain, properties=properties
        )

    def queue_subscribe(
        self,
        topics: str | Iterable[str | tuple[str, SubscribeOptions | int | QoS]],
        *,
        qos: QoS | int = QoS.AT_MOST_ONCE,
        properties: Properties | None = None,
    ) -> int:
        return self.queue_subscription_request(
            self.prepare_subscribe(topics, qos=qos, properties=properties)
        )

    def prepare_subscribe(
        self,
        topics: str | Iterable[str | tuple[str, SubscribeOptions | int | QoS]],
        *,
        qos: QoS | int = QoS.AT_MOST_ONCE,
        properties: Properties | None = None,
    ) -> SubscriptionRequest:
        """Validate a SUBSCRIBE without allocating an identifier."""
        if self.state != ConnectionState.CONNECTED:
            raise NotConnectedError("subscribe requires an active connection")
        if (
            self.config.protocol != MQTTProtocolVersion.MQTTv5
            and properties is not None
            and properties.values
        ):
            raise ProtocolError("SUBSCRIBE properties require MQTT 5")

        subscriptions: list[Subscription] = []
        items = (topics,) if isinstance(topics, str) else topics
        for item in items:
            if isinstance(item, str):
                topic, options = item, SubscribeOptions(qos=QoS(qos))
            else:
                topic, opt = item
                if isinstance(opt, SubscribeOptions):
                    options = opt
                else:
                    options = SubscribeOptions(qos=QoS(opt))
            validate_subscribe_filter(topic)
            self._check_subscribe_capabilities(topic, options, properties)
            subscriptions.append(Subscription(topic=topic, options=options))

        subs = tuple(subscriptions)
        return (
            lambda mid: self.codec.encode_subscribe(mid, subs, properties),
            PacketType.SUBACK,
            len(subs),
        )

    def queue_unsubscribe(self, topics: str | Iterable[str]) -> int:
        return self.queue_subscription_request(self.prepare_unsubscribe(topics))

    def prepare_unsubscribe(self, topics: str | Iterable[str]) -> SubscriptionRequest:
        """Validate an UNSUBSCRIBE without allocating an identifier."""
        if self.state != ConnectionState.CONNECTED:
            raise NotConnectedError("unsubscribe requires an active connection")
        topic_list = (topics,) if isinstance(topics, str) else tuple(topics)
        if not topic_list:
            raise ProtocolError("unsubscribe requires at least one topic")
        for topic in topic_list:
            validate_subscribe_filter(topic)
        return (
            lambda mid: self.codec.encode_unsubscribe(mid, topic_list),
            PacketType.UNSUBACK,
            len(topic_list),
        )

    def queue_subscription_request(self, request: SubscriptionRequest) -> int:
        """Send a request prepared in the same engine critical section."""
        return self._send_subscription_request(*request)

    def _send_subscription_request(
        self,
        encode: Callable[[int], WriteItem],
        ack_type: PacketType,
        expected_count: int,
    ) -> int:
        """Allocate a MID, encode and send, registering the expected ACK shape."""
        mid = self.outbound.packet_ids.allocate()
        try:
            wire = encode(mid)
            self._check_outbound_size(wire)
        except Exception:
            self.outbound.packet_ids.release(mid)
            raise
        self._pending_sub_requests[mid] = (ack_type, expected_count)
        self._send(wire)
        return mid

    def queue_ping(self) -> None:
        if self.state != ConnectionState.CONNECTED:
            raise NotConnectedError("PINGREQ requires an active connection")
        wire = self.codec.pingreq_frame
        self._check_outbound_size(wire)
        self._send(wire)

    def begin_disconnect(
        self,
        reason_code: int = 0,
        properties: Properties | None = None,
    ) -> bytes:
        if self.state not in (ConnectionState.CONNECTING, ConnectionState.CONNECTED):
            raise NotConnectedError("disconnect requires an active connection")
        self._check_disconnect_session_expiry(properties)
        wire = self.codec.encode_disconnect(reason_code, properties)
        self._check_outbound_size(wire)
        self.state = ConnectionState.DISCONNECTING
        return wire

    def _check_disconnect_session_expiry(self, properties: Properties | None) -> None:
        """Refuse extending a session that was never allowed to outlive the connection.

        MQTT 5 §3.14.2.2.2: "If the Session Expiry Interval in the CONNECT packet
        was zero, then it is a Protocol Error to set a non-zero Session Expiry
        Interval in the DISCONNECT packet sent by the Client." A broker can treat
        that as an ungraceful disconnect, which may publish a configured Will.
        Failing locally preserves the semantics requested by clean shutdown.
        """
        if not self.codec.is_mqtt5 or properties is None:
            return
        requested = properties.get("session_expiry_interval")
        if not requested:
            return
        # An absent Session Expiry Interval in CONNECT means zero (§3.1.2.11.2).
        # Use the value encoded on the wire, not the application-owned mutable
        # Properties object retained in EngineConfig.
        if not self._sent_session_expiry_interval:
            raise ProtocolError(
                "Cannot set a non-zero session_expiry_interval on DISCONNECT when "
                "CONNECT declared none (MQTT 5 §3.14.2.2.2); this can make the "
                "shutdown ungraceful and publish a configured Will"
            )

    def _release_pending_subscription_requests(self) -> None:
        """Release connection-scoped SUBSCRIBE/UNSUBSCRIBE packet identifiers."""
        if not self._pending_sub_requests:
            return
        if not self.outbound.holds_packet_ids:
            # No publish MID survives this connection: reset in constant time.
            self.outbound.packet_ids.clear()
        else:
            for mid in self._pending_sub_requests:
                self.outbound.packet_ids.release(mid)
        self._pending_sub_requests.clear()

    def _enter_disconnected(self) -> None:
        """End the connection's state machine and any AUTH exchange on it."""
        self._reauth_in_progress = False
        self._auth_response_due = None
        self.state = ConnectionState.DISCONNECTED

    def notify_transport_closed(self) -> None:
        was = self.state
        self._enter_disconnected()
        self.outbound.transport_closed()
        self.inbound.transport_closed()
        # Release sub/unsub MIDs still in flight — no ACK will arrive now.
        self._release_pending_subscription_requests()
        if was != ConnectionState.DISCONNECTED:
            self._emit(EffectKind.DISCONNECTED, DisconnectInfo(from_broker=False))

    def may_write_store(self, raw: RawPacket) -> bool:
        """Whether handling ``raw`` can write the inflight store.

        Conservative and cheap: a true answer lets a runtime reserve the
        store's write lock before any state changes, a false one promises that
        the handler writes nothing. An automatically acknowledged QoS 1
        PUBLISH writes only to complete a row recovered from an earlier
        session.
        """
        packet_type = raw.packet_type
        if packet_type is PacketType.PUBLISH:
            qos = (raw.flags >> 1) & 0x03
            if qos == 0:
                return False
            return qos != 1 or self.config.manual_ack or self.inbound._stored_inbound > 0
        return packet_type in _STORE_WRITING_PACKETS

    def handle_raw(self, raw: RawPacket) -> MQTTError | None:
        """Apply one packet; return the peer error turned into PROTOCOL_ERROR.

        A returned error is also the last effect emitted. Packets after it
        belong to a failed connection: the caller stops feeding this lot.
        """
        # DISCONNECT is the client's final MQTT Control Packet. The peer may still
        # have packets already in flight before the transport actually closes, but
        # dispatching them could emit ACKs or user-visible effects after DISCONNECT.
        # The same applies to every terminal state: once DISCONNECTED (broker
        # DISCONNECT, refused CONNACK or local teardown), buffered trailing
        # packets would otherwise surface as a PROTOCOL_ERROR that masks the
        # real disconnect reason at the runtime boundary.
        if self.state in (ConnectionState.DISCONNECTING, ConnectionState.DISCONNECTED):
            return None
        try:
            validate_raw_packet(raw)
            handlers = self._handlers_by_state.get(self.state)
            handler = handlers.get(raw.packet_type) if handlers is not None else None
            if handler is None:
                raise ProtocolError(
                    f"Unexpected {raw.packet_type.name} while state={self.state.name}"
                )
            handler(raw)
        except MandatoryResponseTooLargeError:
            # A legal peer packet-size limit can make a mandatory local ACK
            # impossible. Preserve that local failure for the runtime instead
            # of manufacturing a peer-attributed PROTOCOL_ERROR.
            raise
        except AssertionError:
            # An AssertionError raised by engine/session accounting is a local
            # invariant failure. Preserve it for the runtime instead of blaming
            # the peer with a synthetic MQTT protocol error.
            raise
        except (ProtocolError, MalformedPacketError, PacketTooLargeError) as exc:
            # The runtime owns the final wire response for validation/decoding
            # failures that did not already call _protocol_disconnect(). Keep
            # the category so it can select the normative MQTT 5 reason code.
            self._emit(EffectKind.PROTOCOL_ERROR, exc)
            return exc
        except Exception:
            # Any other exception (store/persistence failure, unexpected bug)
            # is local, not a peer protocol violation: it propagates with its
            # original object so the runtime attributes, settles, and
            # reconnect-gates it as a local failure. Terminal broker outcomes
            # already observed were emitted by the handler before raising.
            raise
        return None

    def _validate_connack_v5(self, connack: ConnAckPacket) -> None:
        """Enforce the MQTT 5 CONNACK property obligations before acceptance."""
        connack_method = (
            connack.properties.get("authentication_method")
            if connack.properties is not None
            else None
        )
        if connack_method is not None and connack_method != self._auth_method:
            self._protocol_disconnect(0x82)
            raise ProtocolError("CONNACK authentication_method does not match CONNECT")
        if connack.reason_code == 0 and self._auth_method is not None and connack_method is None:
            self._protocol_disconnect(0x82)
            raise ProtocolError(
                "Successful CONNACK must repeat CONNECT authentication_method [MQTT-4.12.0-5]"
            )
        if (
            connack.properties is not None
            and connack.properties.get("authentication_data") is not None
            and self._auth_method is None
        ):
            self._protocol_disconnect(0x82)
            raise ProtocolError("CONNACK authentication_data requires authentication_method")
        if (
            self._sent_request_response_information == 0
            and connack.properties is not None
            and connack.properties.get("response_information") is not None
        ):
            self._protocol_disconnect(0x82)
            raise ProtocolError("CONNACK response_information was not requested [MQTT-3.1.2-28]")

    def _validate_accepted_connack(self, connack: ConnAckPacket) -> None:
        """Reject a successful CONNACK whose session claims contradict this Client."""
        if self.codec.is_mqtt5 and not self._sent_client_id:
            assigned_client_id = (
                connack.properties.get("assigned_client_identifier")
                if connack.properties is not None
                else None
            )
            if not assigned_client_id:
                self._protocol_disconnect(0x82)
                raise ProtocolError(
                    "Successful CONNACK for an empty ClientID requires a non-empty "
                    "Assigned Client Identifier [MQTT-3.2.2-16]"
                )

        if connack.session_present and self._sent_clean_start:
            # The Server MUST report Session Present 0 after accepting Clean
            # Start/CleanSession 1: MQTT 5 [MQTT-3.2.2-2], MQTT 3.1.1
            # [MQTT-3.2.2-1]. Local inflight records do not make a stale session
            # valid: replaying them would contradict the clean session the
            # Client explicitly requested.
            self._protocol_disconnect(0x82)
            raise ProtocolError(
                "CONNACK reports Session Present after Clean Start [MQTT-3.2.2-1/-2]"
            )
        # Session Present after a request to resume (Clean Start 0) is what
        # the Client asked for, even when it holds no incomplete QoS exchange:
        # a restarted process resumes its broker-side subscriptions this way.
        # MQTTium deliberately does not close the connection here as the
        # letter of [MQTT-3.2.2-4] suggests; see docs/conformance.md.

    def _on_connack(self, raw: RawPacket) -> None:
        if self.state != ConnectionState.CONNECTING:
            raise ProtocolError("Unexpected CONNACK (already negotiated)")
        session_present, reason_code, properties = self.codec.decode_connack(raw.remaining)
        connack = ConnAckPacket(
            session_present=session_present,
            reason_code=reason_code,
            properties=properties,
        )
        if self.codec.is_mqtt5:
            self._validate_connack_v5(connack)
        if connack.reason_code != 0:
            self._enter_disconnected()
            self._emit(EffectKind.CONNACK, connack)
            self._emit(
                EffectKind.DISCONNECTED,
                DisconnectInfo(
                    reason_code=connack.reason_code,
                    properties=connack.properties,
                    from_broker=True,
                ),
            )
            return

        self._validate_accepted_connack(connack)

        self.negotiated = NegotiatedSettings._from_connack(
            connack.properties,
            requested_keepalive=self.config.keepalive,
            requested_session_expiry=self._sent_session_expiry_interval,
            local_client_id=self.config.client_id,
        )
        assigned_client_id = self.negotiated.assigned_client_identifier
        if self._sent_client_id:
            self._session_client_id = self._sent_client_id
        elif assigned_client_id:
            self._session_client_id = assigned_client_id
        peer_maximum_packet_size = self.negotiated.maximum_packet_size
        if (
            self.codec.is_mqtt5
            and peer_maximum_packet_size is not None
            and peer_maximum_packet_size < 4
        ):
            self._enter_disconnected()
            raise MandatoryResponseTooLargeError(
                f"Broker maximum_packet_size {peer_maximum_packet_size} is below the "
                "4-byte minimum required for mandatory QoS acknowledgements"
            )

        if connack.session_present:
            try:
                self.outbound.check_session_replayable()
            except SessionReplayError:
                self._enter_disconnected()
                raise

        self._reauth_in_progress = False
        self._auth_response_due = None
        self.state = ConnectionState.CONNECTED
        self.session_present = connack.session_present
        self._update_session_resume_preference()
        outbound = self.outbound
        if not connack.session_present:
            outbound.purge_after_clean_session(sub_mids_pending=bool(self._pending_sub_requests))
            self.inbound.discard_session()
            outbound.reset_flow_for_connection()
            # Queued messages were admitted against the previous negotiation
            # (or none at all); check them against the new one now. The
            # resumed-session branch needs no second pass: replay_session()
            # validates every record before it is retransmitted or re-queued.
            outbound.fail_queued_violating_negotiation()
        else:
            # Begins by resetting the flow window to the negotiated limit.
            outbound.replay_session()

        self._emit(EffectKind.CONNACK, connack)
        if connack.session_present:
            self.inbound.replay_session()
        outbound.drain()

    def seal_publications(self, mids: Iterable[int]) -> None:
        """Never send again publications whose receipts failed terminally (#521)."""
        self.outbound.seal(mids)

    def continue_inbound_replay(self) -> None:
        """Emit the next bounded batch of restart redeliveries.

        Called by the runtime when it applies `CONTINUE_INBOUND_REPLAY`, i.e.
        once the previous batch has cleared delivery backpressure.
        """
        self.inbound.drain_replay()

    def mark_inbound_delivered(self, mid: int, token: object | None = None) -> None:
        """Record that the application owns an inbound message.

        ``token`` is the MESSAGE effect's ``exchange_token``; a mark for an
        exchange that has since completed is ignored. A persisted QoS 2
        exchange (or a recovered QoS 1 exchange acknowledged automatically)
        is completed only after this commit, so direct engine consumers must
        mark every MESSAGE that ``requires_delivery_mark``.
        """
        self.inbound.mark_delivered(mid, token)

    def ack(self, mid: int, *, message: Message | None = None) -> None:
        """Complete a deferred inbound ACK in manual-ack mode."""
        if self.state is not ConnectionState.CONNECTED:
            raise NotConnectedError("ack requires an active connection")
        self.inbound.ack(mid, message=message)

    def _on_suback(self, raw: RawPacket) -> None:
        # The codes are validated in place; the tuple is built only once the
        # pending request has accepted their count, so an unsolicited or
        # oversized body costs no object per code.
        body = raw.remaining
        mid, pos, properties = self.codec.decode_suback(body)
        self._validate_inbound_problem_information(PacketType.SUBACK, properties)
        self._complete_subscription_request(
            mid,
            PacketType.SUBACK,
            len(body) - pos,
        )
        self._emit(
            EffectKind.SUBACK,
            SubAckPacket(mid=mid, reason_codes=tuple(body[pos:]), properties=properties),
        )

    def _on_unsuback(self, raw: RawPacket) -> None:
        body = raw.remaining
        mid, pos, properties = self.codec.decode_unsuback(body)
        self._validate_inbound_problem_information(PacketType.UNSUBACK, properties)
        reason_count = len(body) - pos if self.codec.is_mqtt5 else None
        self._complete_subscription_request(
            mid,
            PacketType.UNSUBACK,
            reason_count,
        )
        self._emit(
            EffectKind.UNSUBACK,
            UnsubAckPacket(mid=mid, reason_codes=tuple(body[pos:]), properties=properties),
        )

    def _complete_subscription_request(
        self,
        mid: int,
        ack_type: PacketType,
        reason_count: int | None,
    ) -> None:
        expected = self._pending_sub_requests.get(mid)
        if expected is None:
            raise ProtocolError(f"{ack_type.name} for unknown mid {mid}")
        expected_type, expected_count = expected
        if ack_type is not expected_type:
            raise ProtocolError(
                f"Expected {expected_type.name} for mid {mid}, received {ack_type.name}"
            )
        if reason_count is not None and reason_count != expected_count:
            raise ProtocolError(
                f"{ack_type.name} for mid {mid} has {reason_count} reason codes; "
                f"expected {expected_count}"
            )
        del self._pending_sub_requests[mid]
        self.outbound.packet_ids.release(mid)

    def _on_pingresp(self, raw: RawPacket) -> None:
        if raw.remaining:
            raise MalformedPacketError("PINGRESP remaining length must be 0")
        self._emit(EffectKind.PINGRESP)

    def _validate_inbound_problem_information(
        self,
        packet_type: PacketType,
        properties: Properties | None,
    ) -> None:
        """Enforce the Request Problem Information obligation negotiated in CONNECT.

        PUBLISH, CONNACK and DISCONNECT are exempt by specification
        (§3.1.2.11.7) and are never routed through this check.
        """
        if (
            not self.codec.is_mqtt5
            or self._sent_request_problem_information != 0
            or properties is None
        ):
            return
        if properties.get("reason_string") is None and properties.get("user_property") is None:
            return
        self._protocol_disconnect(0x82)
        raise ProtocolError(
            f"{packet_type.name} includes problem information after Request Problem Information=0"
        )

    def _on_disconnect(self, raw: RawPacket) -> None:
        reason_code, properties = self.codec.decode_disconnect(raw.remaining)
        self._enter_disconnected()
        self._release_pending_subscription_requests()
        self._emit(
            EffectKind.DISCONNECTED,
            DisconnectInfo(
                reason_code=reason_code,
                properties=properties,
                from_broker=True,
            ),
        )
        if (
            self.codec.is_mqtt5
            and properties is not None
            and properties.get("session_expiry_interval") is not None
        ):
            # The DISCONNECTED effect above still stands; this only adds the
            # PROTOCOL_ERROR effect via handle_raw, as before.
            raise ProtocolError(
                "Server must not send Session Expiry Interval in DISCONNECT [MQTT-3.14.2-2]"
            )

    def _on_auth(self, raw: RawPacket) -> None:
        if not self.codec.is_mqtt5:
            self._protocol_disconnect(0x82)
            raise ProtocolError("AUTH is not valid in MQTT 3.1.1")
        reason_code, properties = self.codec.decode_auth(raw.remaining)
        packet = AuthPacket(reason_code=reason_code, properties=properties)
        self._validate_inbound_problem_information(PacketType.AUTH, packet.properties)
        if self._auth_method is None:
            self._protocol_disconnect(0x82)
            raise ProtocolError("Broker AUTH is invalid without authentication_method in CONNECT")
        packet_method = (
            packet.properties.get("authentication_method")
            if packet.properties is not None
            else None
        )
        if packet_method != self._auth_method:
            self._protocol_disconnect(0x82)
            if packet_method is None:
                raise ProtocolError(
                    "AUTH must repeat CONNECT authentication_method [MQTT-4.12.0-5]"
                )
            raise ProtocolError("AUTH authentication_method does not match CONNECT")
        if packet.reason_code == 0x19:
            # MQTT 5 Table 3-11 assigns Re-authenticate to Client→Server only.
            self._protocol_disconnect(0x82)
            raise ProtocolError("Broker must not send Re-authenticate AUTH (0x19)")
        if self.state is ConnectionState.CONNECTING:
            if packet.reason_code != 0x18:
                self._protocol_disconnect(0x82)
                raise ProtocolError(
                    "Server AUTH during initial authentication must use Continue "
                    "authentication (0x18) [MQTT-4.12.0-2]"
                )
        elif self.state is ConnectionState.CONNECTED:
            if not self._reauth_in_progress:
                self._protocol_disconnect(0x82)
                raise ProtocolError(
                    "Server AUTH while connected requires Client-initiated re-authentication"
                )
            if packet.reason_code == 0x00:
                self._reauth_in_progress = False
                self._auth_response_due = None
            elif packet.reason_code != 0x18:
                self._protocol_disconnect(0x82)
                raise ProtocolError("Invalid Server AUTH reason during re-authentication")
        if packet.reason_code == 0x18 and self._auth_response_due is not None:
            # The exchange alternates: the Server sends Continue authentication
            # and the Client responds with a further AUTH [MQTT-4.12.0-2]
            # [MQTT-4.12.0-3]. A second challenge before that response is out
            # of sequence; accepting it would also let the broker queue
            # challenges faster than the handler answers them.
            self._protocol_disconnect(0x82)
            raise ProtocolError("Server AUTH challenge sent before the previous one was answered")
        if not self.config.accept_auth:
            # The peer continued an exchange the runtime cannot service. This is
            # a protocol failure on the active connection, not a CONNACK refusal.
            self._protocol_disconnect(0x82)
            return
        challenge = None
        if packet.reason_code == 0x18:
            self._auth_challenges += 1
            challenge = self._auth_response_due = self._auth_challenges
        self._effects.append(EngineEffect(EffectKind.AUTH, packet, exchange_token=challenge))

    def _protocol_disconnect(self, reason_code: int) -> None:
        """Tear the connection down, announcing why when the version allows it."""
        if self.codec.is_mqtt5:
            # MQTT 3.1.1 DISCONNECT carries no reason code. MQTT 5 does, but a
            # negotiated Maximum Packet Size can make even the normative error
            # packet impossible to send. Connection state must still become
            # terminal in that case.
            packet = self.codec.encode_disconnect(reason_code)
            try:
                self._check_outbound_size(packet)
            except PacketTooLargeError:
                pass
            else:
                self._send(packet)
        self._enter_disconnected()
        self._release_pending_subscription_requests()
        self._emit(
            EffectKind.DISCONNECTED,
            DisconnectInfo(reason_code=reason_code, from_broker=False),
        )

    def respond_auth(
        self,
        challenge: object,
        reason_code: int = 0x18,
        properties: Properties | None = None,
    ) -> bool:
        """Answer a Server AUTH challenge if the exchange still waits on it.

        ``challenge`` is the AUTH effect's ``exchange_token``. Returns False,
        sending nothing, when the exchange has since succeeded, moved to a
        newer challenge or ended with its connection: the answer is stale,
        not a local error (#528, #535).
        """
        if challenge is None or challenge != self._auth_response_due:
            return False
        if self.state not in (ConnectionState.CONNECTING, ConnectionState.CONNECTED):
            return False
        self.queue_auth(reason_code=reason_code, properties=properties)
        return True

    def queue_auth(
        self,
        reason_code: int = 0x19,
        properties: Properties | None = None,
    ) -> None:
        """Queue a client AUTH (continue / re-authenticate). MQTT 5 only."""
        if self.config.protocol != MQTTProtocolVersion.MQTTv5:
            raise ProtocolError("AUTH requires MQTT 5")
        if self.state not in (ConnectionState.CONNECTING, ConnectionState.CONNECTED):
            raise NotConnectedError("AUTH requires an active or pending connection")
        if self._auth_method is None:
            raise ProtocolError("AUTH requires authentication_method in CONNECT")
        if reason_code not in _CLIENT_AUTH_REASON_CODES:
            # MQTT 5 Table 3-11 assigns a sender to each Authenticate Reason
            # Code: 0x00 (Success) is the Server's, and only 0x18 (Continue
            # authentication) and 0x19 (Re-authenticate) may come from a Client.
            # [MQTT-3.15.2-1] requires the sender to use one of them.
            raise ProtocolError(
                f"AUTH reason_code 0x{reason_code:02X} is not one a Client may send; "
                "use 0x18 (Continue authentication) or 0x19 (Re-authenticate)"
            )
        if reason_code == 0x19:
            if self.state is not ConnectionState.CONNECTED:
                raise ProtocolError("Re-authenticate AUTH requires a connected session")
            if self._reauth_in_progress:
                raise ProtocolError("Re-authentication is already in progress")
        elif self.state is ConnectionState.CONNECTED and not self._reauth_in_progress:
            raise ProtocolError("Continue authentication AUTH requires an active re-authentication")
        auth_properties = Properties(
            values=dict(properties.values) if properties is not None else {}
        )
        method = auth_properties.get("authentication_method")
        if method is not None and method != self._auth_method:
            raise ProtocolError("AUTH authentication_method does not match CONNECT")
        if method is None:
            auth_properties = Properties(
                {**auth_properties.values, "authentication_method": self._auth_method}
            )
        wire = AuthPacket(
            reason_code=reason_code,
            properties=auth_properties,
        ).encode(self.config.protocol)
        self._check_outbound_size(wire)
        self._send(wire)
        # One answer per challenge; a Re-authenticate starts a new exchange.
        self._auth_response_due = None
        if reason_code == 0x19:
            self._reauth_in_progress = True

    def _check_outbound_size(self, wire: WriteItem) -> None:
        limit = self.negotiated.maximum_packet_size
        if limit is None:
            return
        size = item_size(wire)
        if size > limit:
            raise PacketTooLargeError(
                f"Encoded packet size {size} exceeds broker maximum_packet_size {limit}"
            )

    def _check_subscribe_capabilities(
        self,
        topic: str,
        options: SubscribeOptions,
        properties: Properties | None,
    ) -> None:
        if topic.startswith("$share/") and options.no_local:
            raise ProtocolError("No Local must be 0 for a shared subscription")
        if topic.startswith("$share/") and not self.negotiated.shared_subscription_available:
            raise ProtocolError("Broker does not support shared subscriptions")
        if ("+" in topic or "#" in topic) and not self.negotiated.wildcard_subscription_available:
            raise ProtocolError("Broker does not support wildcard subscriptions")
        if (
            properties
            and properties.get("subscription_identifier") is not None
            and not self.negotiated.subscription_identifier_available
        ):
            raise ProtocolError("Broker does not support subscription identifiers")

    def _update_session_resume_preference(self) -> None:
        """Next CONNECT should use Clean Start 0 when the session is durable."""
        if self.config.protocol == MQTTProtocolVersion.MQTTv5:
            expiry = self.negotiated.session_expiry_interval
            self._prefer_session_resume = bool(expiry)
        else:
            self._prefer_session_resume = not self.config.clean_start

    @property
    def effective_client_id(self) -> str:
        """ClientID identifying the active or most recently attempted Session."""
        return (
            self.negotiated.assigned_client_identifier
            or self._sent_client_id
            or self.config.client_id
        )
