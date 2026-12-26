"""A raw MQTT 5 peer and the broker's process, for `recovery.py`.

They read the wire and the journal of the broker with code of their own: none of
the broker's, and none of a client library.
"""
import importlib.util
import json
import signal
import socket
import ssl
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

PKI = Path(__file__).resolve().parents[4] / "tests/pki/demo-pki.py"
spec = importlib.util.spec_from_file_location("demo_pki", PKI)
pki_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pki_module)

STATUS = "atelier/capteur-1/status"
MAX_BODY = 1 << 20


def require(value, code, detail=""):
    if not value:
        raise AssertionError(f"{code}: {detail}")


def variable_integer(value):
    encoded = bytearray()
    while True:
        value, digit = value >> 7, value & 127
        encoded.append(digit | (0x80 if value else 0))
        if not value:
            return bytes(encoded)


def read_variable(data):
    """The variable integer that `data` begins with, and its length: None if
    more bytes are needed."""
    value = 0
    for index, digit in enumerate(data[:4]):
        value |= (digit & 127) << 7 * index
        if not digit & 128:
            require(bytes(data[:index + 1]) == variable_integer(value), "length_not_in_its_shortest_form")
            return value, index + 1
    require(len(data) < 4, "malformed_length")
    return None


def utf8(text):
    raw = text.encode()
    return len(raw).to_bytes(2, "big") + raw


def packet(header, body):
    return bytes([header]) + variable_integer(len(body)) + body


@dataclass(frozen=True)
class Frame:
    header: int
    body: bytes

    @property
    def kind(self):
        return self.header & 0xF0


class FrameDecoder:
    def __init__(self):
        self.buffer = bytearray()

    def feed(self, data):
        self.buffer += data
        frames = []
        while length := read_variable(self.buffer[1:5]):
            body, start = length[0], 1 + length[1]
            require(body <= MAX_BODY, "packet_too_long")
            if len(self.buffer) < start + body:
                break
            frames.append(Frame(self.buffer[0], bytes(self.buffer[start:start + body])))
            del self.buffer[:start + body]
        return frames

    def finish(self):
        require(not self.buffer, "cut_packet")


@dataclass(frozen=True)
class Publication:
    packet_id: int | None
    topic: str
    payload: bytes
    qos: int
    dup: bool
    retain: bool


def decode_publish(frame):
    """A PUBLISH whose only property may be its Message Expiry Interval."""
    qos, dup, body = frame.header >> 1 & 3, bool(frame.header & 8), frame.body
    require(frame.kind == 0x30 and qos <= 1 and not (dup and qos == 0), "publish_header", hex(frame.header))
    at = 2 + int.from_bytes(body[:2], "big")
    require(2 < at < len(body), "publish_topic")
    topic = body[2:at].decode()
    require(not set("\0+#") & set(topic), "publish_topic")
    packet_id = None
    if qos:
        packet_id = int.from_bytes(body[at:at + 2], "big")
        require(packet_id, "publish_identifier")
        at += 2
    length = read_variable(body[at:at + 4])
    require(length, "publish_properties")
    start = at + length[1]
    end = start + length[0]
    properties = body[start:end]
    require(end <= len(body) and (not properties or len(properties) == 5 and properties[0] == 2),
            "publish_properties", properties.hex())
    return Publication(packet_id, topic, body[end:], qos, dup, bool(frame.header & 1))


def client_context(pki, name):
    context = ssl.create_default_context(cafile=str(pki / "ca.crt"))
    context.minimum_version = context.maximum_version = ssl.TLSVersion.TLSv1_3
    context.load_cert_chain(pki / f"{name}.crt", pki / f"{name}.key")
    return context


def tls_args(pki):
    return ("--tls-cert", str(pki / "server.crt"), "--tls-key", str(pki / "server.key"),
            "--client-ca", str(pki / "ca.crt"), "--identities", str(pki / "identities.json"))


class Peer:
    def __init__(self, broker, context):
        self.tls = context is not None
        self.decoder = FrameDecoder()
        self.frames = []
        self.publications = []
        self.socket = socket.create_connection(broker.address, timeout=3)
        if context is not None:
            try:
                self.socket = context.wrap_socket(self.socket, server_hostname="127.0.0.1")
                require(self.socket.version() == "TLSv1.3" and not self.socket.session_reused, "tls_profile")
            except BaseException:
                self.socket.close()
                raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.socket.close()

    def send(self, data):
        self.socket.sendall(data)

    def poll(self, timeout=5):
        """The next packet, a read of the socket at a time: a TLS socket may
        hold decrypted bytes that `select` does not see."""
        deadline = time.monotonic() + timeout
        while not self.frames:
            self.socket.settimeout(max(.001, deadline - time.monotonic()))
            try:
                data = self.socket.recv(65536)
            finally:
                self.socket.settimeout(3)
            if not data:
                self.decoder.finish()
                raise AssertionError("the broker has closed the connection")
            self.frames += self.decoder.feed(data)
        return self.frames.pop(0)

    def expect(self, kind, identifier=None):
        """The next packet, of this kind; an acknowledgement is of success."""
        frame = self.poll()
        require(frame.kind == kind, "unexpected_packet", f"{frame.header:02x} for {kind:02x}")
        if identifier is not None:
            require(int.from_bytes(frame.body[:2], "big") == identifier, "identifier", frame.body.hex())
            require(frame.body[2:3] in (b"", b"\0", b"\x10"), "refused", frame.body.hex())
        return frame

    def wait(self, kind):
        """The next packet of this kind: publications that come before are kept."""
        while (frame := self.poll()).kind == 0x30 != kind:
            self.publications.append(decode_publish(frame))
        require(frame.kind == kind, "unexpected_packet", f"{frame.header:02x} for {kind:02x}")
        return frame

    def open(self, client_id, *, expiry, will=None, will_retain=False):
        """Clean Start 0. Whether the broker had the session."""
        flags = (0x0C | will_retain << 5) if will else 0
        properties = b"\x11" + expiry.to_bytes(4, "big") + b"\x21\0\x08"
        body = b"\0\x04MQTT\x05" + bytes([flags]) + b"\0\x1e" + variable_integer(len(properties)) + properties
        body += utf8(client_id)
        if will:
            topic, payload = will
            body += b"\0" + utf8(topic) + len(payload).to_bytes(2, "big") + payload
        self.send(packet(0x10, body))
        answer = self.expect(0x20).body
        require(len(answer) >= 3 and answer[0] <= 1 and answer[1] == 0, "connack", answer.hex())
        return answer[0] == 1

    def subscribe(self, identifier, filters):
        body = identifier.to_bytes(2, "big") + b"\0" + b"".join(utf8(name) + bytes([qos]) for name, qos in filters)
        self.send(packet(0x82, body))
        granted = identifier.to_bytes(2, "big") + b"\0" + bytes(qos for _, qos in filters)
        require((answer := self.wait(0x90).body) == granted, "suback", answer.hex())

    def publish(self, topic, payload, mid=1, *, expiry=None):
        properties = b"" if expiry is None else b"\x02" + expiry.to_bytes(4, "big")
        body = utf8(topic) + mid.to_bytes(2, "big") + bytes([len(properties)]) + properties + payload
        self.send(packet(0x32, body))
        self.expect(0x40, mid)

    def message(self, payload):
        """The next publication, which it acknowledges."""
        value = self.publications.pop(0) if self.publications else decode_publish(self.expect(0x30))
        require(value.payload == payload, "another_payload", value.payload[:64])
        if value.packet_id:
            self.send(packet(0x40, value.packet_id.to_bytes(2, "big")))
        return value

    def ping(self):
        self.send(b"\xc0\0")
        self.wait(0xD0)


class Broker:
    def __init__(self, binary, case, *, label, pauses=(), extra_args=()):
        case.mkdir(parents=True, exist_ok=True)
        self.db = case / "store.sqlite"
        self.events_path = case / f"{label}.events.jsonl"
        self.control = case / f"{label}.control"
        self.control.mkdir()
        command = [str(binary.resolve()), "--db", str(self.db), "--listen", "127.0.0.1:0",
                   "--events", str(self.events_path)]
        if pauses:
            command += ["--test-control", str(self.control), "--test-pause", ",".join(pauses)]
        self.stderr_path = case / f"{label}.stderr"
        with self.stderr_path.open("wb") as stderr:
            self.process = subprocess.Popen([*command, *extra_args], stdout=subprocess.DEVNULL, stderr=stderr)
        self.address = None

    def events(self):
        if not self.events_path.is_file():
            return []
        with self.events_path.open("rb") as stream:
            events = []
            for line in stream:
                if not line.endswith(b"\n"):
                    # A later read on this descriptor could see only the suffix.
                    # Start the next poll from the beginning of the journal.
                    break
                events.append(json.loads(line))
        assert all(event["pid"] == self.process.pid for event in events)
        return events

    def wait_event(self, kind, *, point=None, after=-1, timeout=8):
        def reached():
            return next((event for event in self.events() if event["kind"] == kind and int(event["seq"]) > after
                         and (point is None or event.get("point") == point)), None)

        return observed(self, reached, f"{kind}/{point}", timeout)

    def ready(self):
        event = self.wait_event("ready")
        host, port = event["details"]["address"].rsplit(":", 1)
        self.address = (host, int(port))
        return event

    def release(self, point):
        (self.control / f"release-{point}").touch(exist_ok=False)

    def stop(self, *, killed=False):
        self.process.send_signal(signal.SIGKILL if killed else signal.SIGTERM)
        status = self.process.wait(timeout=8)
        require(status == (-signal.SIGKILL if killed else 0), "exit_status", str(status))
        return status

    def cleanup(self):
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=3)


def observed(broker, probe, what, seconds=5):
    stop = time.monotonic() + seconds
    while time.monotonic() < stop:
        ended = broker.process.poll() is not None
        # What it wrote just before its end is read after it.
        if value := probe():
            return value
        require(not ended, what, "the broker has ended")
        time.sleep(.005)
    raise AssertionError(f"not observed: {what}")


def latest(broker):
    return int(broker.events()[-1]["seq"])
