#!/usr/bin/env python3
"""Finite system reception of protected outgoing QoS 1 identifier reuse.

Public clients establish application reception; a packet-aware TCP observer
records actual wire identifiers; correlated product facts and independent SQL
snapshots establish durable completion. This is not fixture qualification.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter, deque
import hashlib
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import threading
import time

from external_mqttium import client_identity
from pubsub_probe import PubsubWire, decode_publish, durable, puback_packet, session_key
from pubsub_reception import accounts_consistent, assignment, drained, until
from pubsub_reception import Client, publisher
from receipt_reception import PahoPeer, storage_sample, wait_committed_resolution
from tcp_probe import (Frame, FrameDecoder, ReceiptFailure, operation_hex, packet,
                       publish_packet, pubrel_packet, require, write_json)
from tcp_reception import Broker, writer_available


TARGET_DELIVERIES = 65537
MAX_DELIVERIES = 70000
MAX_PACKET = 65536
MAX_LIVE = 128
MAX_LEDGER_BYTES = 128 * 1024 * 1024
ACTION_TIMEOUT = 12
RUN_TIMEOUT = 3600


class Ledger:
    """A bounded streamed transcript, with no historical message map in RAM."""
    def __init__(self, path: Path, maximum: int = MAX_LEDGER_BYTES):
        self.path, self.maximum = path, maximum
        self.stream = path.open("xb")
        self.digest = hashlib.sha256()
        self.records = self.bytes = 0

    def record(self, kind: str, **fields):
        record = {"kind": kind, "sequence": self.records,
                  "monotonic_ns": str(time.monotonic_ns()), **fields}
        raw = (json.dumps(record, sort_keys=True) + "\n").encode()
        require(len(raw) <= 4096 and self.bytes + len(raw) <= self.maximum, "pi_ledger_budget")
        self.stream.write(raw)
        self.digest.update(raw)
        self.records += 1
        self.bytes += len(raw)

    def flush(self):
        self.stream.flush()
        os.fsync(self.stream.fileno())

    def close(self):
        if not self.stream.closed:
            self.flush()
            self.stream.close()

    def identity(self):
        return {"path": str(self.path), "records": self.records, "bytes": self.bytes,
                "sha256": self.digest.hexdigest()}


class WireOccurrences:
    """Independent wire facts for one serial, numbered normal stream.

    This map describes currently unacknowledged *wire* exchanges only. It does
    not assign the broker's causal claim identity or authorize its release.
    """
    def __init__(self, prefix: bytes, limit: int, ledger):
        self.prefix, self.limit, self.ledger = prefix, limit, ledger
        self.active = {}
        self.pending = {}
        self.publishes = self.acks = self.reuses = 0
        self.seen_identifiers = bytearray(8192)
        self.unique_identifiers = 0

    def publish(self, frame: Frame):
        publication = decode_publish(frame)
        require(publication.qos == 1 and publication.packet_id is not None,
                "normal_outgoing_not_qos1")
        require(not publication.dup, "new_claim_has_dup")
        raw_number = publication.payload[len(self.prefix):]
        require(publication.payload.startswith(self.prefix) and len(raw_number) == 8
                and raw_number.isdigit(), "numbered_payload_invalid")
        number = int(raw_number)
        require(number == self.publishes + 1 and number <= self.limit,
                "recipient_sequence_repeated_or_missing", str(number))
        identifier = publication.packet_id
        require(identifier not in self.active, "wire_identifier_reused_while_unacknowledged")
        require(len(self.active) < MAX_LIVE and len(self.pending) < MAX_LIVE, "wire_observer_live_budget")
        byte, bit = divmod(identifier, 8)
        if self.seen_identifiers[byte] & (1 << bit):
            self.reuses += 1
        else:
            self.seen_identifiers[byte] |= 1 << bit
            self.unique_identifiers += 1
        observed = {"number": number, "packet_id": identifier, "dup": publication.dup,
                    "topic": publication.topic, "payload_sha256": hashlib.sha256(publication.payload).hexdigest(),
                    "publish_hex": packet(frame.header, frame.body).hex(),
                    "puback_seen": False, "puback_forwarded": False}
        self.active[identifier] = number
        self.pending[number] = observed
        self.publishes += 1
        self.ledger.record("wire_publish", **observed)

    def acknowledge(self, frame: Frame):
        identifier, reason = frame.ack()
        require(reason == 0 and identifier in self.active, "normal_puback_target_invalid")
        number = self.active.pop(identifier)
        observed = self.pending[number]
        observed["puback_seen"] = True
        observed["puback_hex"] = packet(frame.header, frame.body).hex()
        self.acks += 1
        self.ledger.record("wire_puback_observed", number=number, packet_id=identifier,
                           reason=reason, bytes=observed["puback_hex"])
        return number

    def forwarded(self, number: int):
        self.pending[number]["puback_forwarded"] = True

    def take(self, number: int):
        observed = self.pending.get(number)
        if observed and observed["puback_forwarded"]:
            return self.pending.pop(number)
        return None


class PacketProxy:
    """One bounded, packet-aware, byte-preserving TCP forwarding thread."""
    def __init__(self, upstream: tuple[str, int], case: Path, *, prefix=b"pi-main:", limit=TARGET_DELIVERIES):
        self.upstream = upstream
        self.ledger = Ledger(case / "wire.jsonl")
        self.protocol = WireOccurrences(prefix, limit, self.ledger)
        self.lock = threading.Condition()
        self.stop_event = threading.Event()
        self.error = None
        self.connections = 0
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(1)
        self.listener.setblocking(False)
        self.address = self.listener.getsockname()
        self.thread = threading.Thread(target=self._run, name="pi-packet-observer", daemon=True)
        self.thread.start()

    def _run(self):
        peers = []
        try:
            while not self.stop_event.is_set():
                if select.select([self.listener], [], [], .05)[0]:
                    downstream, _ = self.listener.accept()
                    upstream = socket.create_connection(self.upstream, timeout=3)
                    peers = [downstream, upstream]
                    self.connections += 1
                    break
            if not peers:
                return
            for peer in peers:
                peer.setblocking(False)
            decoders = [FrameDecoder(MAX_PACKET), FrameDecoder(MAX_PACKET)]
            buffers = [bytearray(), bytearray()]
            enqueued = [0, 0]
            written = [0, 0]
            ack_marks = deque()
            ended = [False, False]
            shutdown = [False, False]
            while not self.stop_event.is_set() and not all(ended):
                readers = [peers[index] for index in range(2) if not ended[index] and not buffers[index]]
                writers = [peers[1 - index] for index in range(2) if buffers[index]]
                readable, writable, _ = select.select(readers, writers, [], .05)
                for index in range(2):
                    if peers[index] in readable:
                        data = peers[index].recv(4096)
                        if not data:
                            decoders[index].finish()
                            ended[index] = True
                        else:
                            for frame in decoders[index].feed(data):
                                raw = packet(frame.header, frame.body)
                                with self.lock:
                                    if index == 1 and frame.kind == 0x30:
                                        self.protocol.publish(frame)
                                    if index == 0 and frame.kind == 0x40:
                                        number = self.protocol.acknowledge(frame)
                                        ack_marks.append((enqueued[index] + len(raw), number))
                                    buffers[index].extend(raw)
                                    enqueued[index] += len(raw)
                                    require(len(buffers[index]) <= 2 * (MAX_PACKET + 5), "proxy_buffer_budget")
                                    self.lock.notify_all()
                    if peers[1 - index] in writable and buffers[index]:
                        sent = peers[1 - index].send(buffers[index])
                        require(sent > 0, "proxy_write_no_progress")
                        del buffers[index][:sent]
                        written[index] += sent
                        if index == 0:
                            with self.lock:
                                while ack_marks and ack_marks[0][0] <= written[index]:
                                    _, number = ack_marks.popleft()
                                    self.protocol.forwarded(number)
                                self.lock.notify_all()
                    if ended[index] and not buffers[index] and not shutdown[index]:
                        peers[1 - index].shutdown(socket.SHUT_WR)
                        shutdown[index] = True
            self.ledger.record("proxy_end", connections=self.connections,
                               publishes=self.protocol.publishes, acknowledgements=self.protocol.acks)
        except Exception as error:
            with self.lock:
                self.error = error
                self.lock.notify_all()
        finally:
            for peer in peers:
                peer.close()
            self.listener.close()
            self.ledger.close()

    def take(self, number: int, timeout=ACTION_TIMEOUT):
        deadline = time.monotonic() + timeout
        with self.lock:
            while time.monotonic() < deadline:
                if self.error:
                    raise self.error
                observed = self.protocol.take(number)
                if observed:
                    return observed
                self.lock.wait(min(.05, max(0, deadline - time.monotonic())))
        raise ReceiptFailure("wire_puback_not_forwarded", str(number))

    def close(self):
        self.stop_event.set()
        self.thread.join(timeout=3)
        require(not self.thread.is_alive(), "proxy_thread_survived")
        if self.error:
            raise self.error

    def summary(self):
        return {"connections": self.connections, "publish_frames": self.protocol.publishes,
                "puback_frames": self.protocol.acks, "identifier_reuses": self.protocol.reuses,
                "unique_identifiers": self.protocol.unique_identifiers,
                "live_wire_exchanges": len(self.protocol.active), "pending_observations": len(self.protocol.pending),
                "ledger": self.ledger.identity(), "observer_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                "packet_limit": MAX_PACKET, "direction_buffer_limit": 2 * (MAX_PACKET + 5)}


class FinishCursor:
    """Read all product records once; retain only live claim/Finish pairs."""
    def __init__(self, broker: Broker):
        self.broker = broker
        self.offsets = {}
        self.last_sequence = 0
        self.counts = Counter()
        self.active = {}
        self.by_identifier = {}
        self.order = deque()
        self.finishes = 0
        self.last_claim = self.last_publication = 0
        self.last_finish = self.last_finished_publication = 0
        self.recent_finishes = deque()
        self.recent_finish_set = set()
        self.duplicate_finishes = 0
        self.origin = None
        self.connection = None

    def read(self):
        records = []
        live_streams = set()
        offsets = dict(self.offsets)
        for path in sorted(self.broker.events_path.parent.glob(self.broker.events_path.name + "*")):
            if not path.is_file():
                return
            try:
                stream = path.open("rb")
            except FileNotFoundError:
                # Rotation renames current→previous before creating current.
                # Retry on the caller's bounded next poll, without consuming
                # buffered records or any offsets from this incomplete scan.
                return
            with stream:
                inode = os.fstat(stream.fileno()).st_ino
                first = stream.readline(2049)
                if not first or not first.endswith(b"\n"):
                    return
                require(len(first) <= 2048, "product_event_record_budget")
                # A later rotation may recycle a retired inode. Its first
                # sequence identifies the new stream even if it has already
                # grown beyond the retired stream's offset.
                generation = (inode, int(json.loads(first)["seq"]))
                live_streams.add(generation)
                offset = offsets.get(generation, 0)
                stream.seek(offset)
                while True:
                    raw = stream.readline(2049)
                    if not raw or not raw.endswith(b"\n"):
                        break
                    require(len(raw) <= 2048, "product_event_record_budget")
                    records.append(json.loads(raw))
                    require(len(records) <= 16384, "product_event_window_budget")
                    offset = stream.tell()
                offsets[generation] = offset
        self.offsets = {generation: value for generation, value in offsets.items()
                        if generation in live_streams}
        require(len(self.offsets) <= 4, "product_log_rotation_budget")
        for event in sorted(records, key=lambda row: int(row["seq"])):
            sequence = int(event["seq"])
            if sequence <= self.last_sequence:
                continue
            require(sequence == self.last_sequence + 1, "product_event_observation_gap")
            require(event["pid"] == self.broker.process.pid, "wrong_product_event_pid")
            self.last_sequence = sequence
            self.counts[event["kind"]] += 1
            details = event.get("details", {})
            if event["kind"] == "frame_queued" and details.get("packet_kind") == "PUBLISH":
                identifier = details["packet_id"]
                occupied = self.by_identifier.get(identifier)
                require(occupied is None or occupied["finish"] is not None,
                        "pi_reused_before_finish_known")
                require(not details["dup"] and details["delivery"] not in self.active,
                        "normal_delivery_replayed")
                claim = tuple(map(int, details["claim"].split("/")))
                publication = tuple(map(int, details["delivery"].split("/")))
                require(len(claim) == 4 and len(publication) == 5, "product_identity_encoding")
                self.origin = self.origin or claim[:3]
                self.connection = self.connection or event["connection"]
                require(claim[:3] == self.origin and publication[:3] == self.origin
                        and claim[3] > self.last_claim and publication[3] > self.last_publication,
                        "new_claim_identity_reused")
                require(event["connection"] == self.connection, "subscriber_connection_changed")
                self.last_claim, self.last_publication = claim[3], publication[3]
                entry = {"delivery": details["delivery"], "claim": details["claim"],
                         "packet_id": identifier, "dup": details["dup"], "effect": details["effect"],
                         "queued_sequence": event["seq"], "connection": event["connection"], "finish": None}
                require(len(self.active) < MAX_LIVE, "claim_observer_live_budget")
                self.active[entry["delivery"]] = entry
                self.by_identifier[identifier] = entry
                self.order.append(entry)
            if event["kind"] == "core_finish_observed":
                entry = self.active.get(details["delivery"])
                operation = tuple(int(event["operation"][key]) for key in
                                  ("incarnation", "epoch", "owner", "sequence"))
                publication = tuple(map(int, details["delivery"].split("/")))
                pair = (operation, details["delivery"])
                if pair in self.recent_finish_set or operation[3] <= self.last_finish:
                    require(operation[:3] == self.origin and publication[:3] == self.origin
                            and publication[3] <= self.last_finished_publication,
                            "old_finish_rebound_to_new_delivery")
                    self.duplicate_finishes += 1
                    continue
                require(entry is not None and entry["finish"] is None, "unexpected_finish_identity")
                entry["finish"] = {"operation": event["operation"], "event_sequence": event["seq"]}
                self.finishes += 1
                self.last_finish, self.last_finished_publication = operation[3], publication[3]
                self.recent_finishes.append(pair)
                self.recent_finish_set.add(pair)
                if len(self.recent_finishes) > MAX_LIVE:
                    self.recent_finish_set.remove(self.recent_finishes.popleft())

    def take(self, identifier: int, timeout=ACTION_TIMEOUT):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.read()
            if self.order and self.order[0]["finish"] is not None:
                entry = self.order.popleft()
                require(entry["packet_id"] == identifier, "wire_and_claim_identifier_differ")
                del self.active[entry["delivery"]]
                if self.by_identifier.get(identifier) is entry:
                    del self.by_identifier[identifier]
                return entry
            require(self.broker.process.poll() is None, "broker_exited_before_finish")
            time.sleep(.001)
        raise ReceiptFailure("durable_finish_not_observed")


async def numbered_deliveries(broker: Broker, case: Path, count: int):
    from mqttium import MQTTProtocolVersion
    from mqttium.api import AsyncClient, Properties
    require(1 <= count <= MAX_DELIVERIES, "delivery_budget_invalid")
    topic, prefix = "reception/pi-main", b"pi-main:"
    proxy = PacketProxy(broker.address, case, prefix=prefix, limit=count)
    peer = None
    client = AsyncClient("pi-main-mqttium", protocol=MQTTProtocolVersion.MQTTv5,
                         clean_start=False, keepalive=10,
                         connect_properties=Properties({"session_expiry_interval": 0xFFFFFFFF}),
                         maximum_packet_size=65536, max_outbound_inflight=8,
                         max_write_queue_messages=16, max_write_queue_bytes=65536)
    ledger = Ledger(case / "deliveries.jsonl")
    cursor = FinishCursor(broker)
    result = {"mqttium_identity": client_identity(), "parameters": {"deliveries": count,
              "action_timeout_s": ACTION_TIMEOUT, "run_timeout_s": RUN_TIMEOUT,
              "max_outbound_inflight": 8, "sql_cleanup": False}, "windows": []}
    started = previous = time.monotonic_ns()
    try:
        peer = await asyncio.to_thread(PahoPeer, proxy.address, topic)
        result["paho_identity"] = peer.identity
        acknowledgement = await client.connect(*broker.address, timeout=3)
        require(not acknowledgement.session_present and acknowledgement.reason_code == 0,
                "publisher_connect_refused")
        for number in range(1, count + 1):
            payload = prefix + f"{number:08d}".encode()
            receipt = await client.publish(topic, payload, qos=1, retain=False, timeout=ACTION_TIMEOUT)
            await receipt.wait(timeout=ACTION_TIMEOUT)
            require(receipt.is_done() and receipt.exception() is None, "publisher_receipt_failed")
            received = await asyncio.to_thread(peer.receive, topic, payload)
            wire = await asyncio.to_thread(proxy.take, number)
            completed = await asyncio.to_thread(cursor.take, wire["packet_id"])
            require(received["packet_id"] == wire["packet_id"], "client_and_wire_identifier_differ")
            ledger.record("delivery_finished", number=number, wire=wire, claim=completed,
                          publisher_client_mid=receipt.mid, recipient=received)
            if number % 1024 == 0 or number == count:
                ledger.flush()
                now = time.monotonic_ns()
                sample = {"received_and_finished": number, "elapsed_ms": (now - started) / 1e6,
                          "window_ms": (now - previous) / 1e6, "storage": storage_sample(broker),
                          "finish_events": cursor.finishes, "product_event_counts": dict(cursor.counts),
                          "wire_identifier_reuses": proxy.protocol.reuses}
                previous = now
                require(cursor.finishes == number and proxy.protocol.publishes == number,
                        "delivery_finish_count_disagrees")
                result["windows"].append(sample)
                write_json(case / "progress.json", {**result, "status": "RUNNING"})
                print(json.dumps({"kind": "pi_window", "received_and_finished": number,
                                  "reuses": proxy.protocol.reuses, "window_ms": sample["window_ms"]}), flush=True)
        result["publisher_connections"] = client.stats().connections
        result["subscriber_connections"] = peer.connect_count
        require(result["publisher_connections"] == result["subscriber_connections"] == proxy.connections == 1,
                "normal_connection_replaced")
        require(cursor.finishes == count and not cursor.active, "unfinished_numbered_deliveries")
        if count >= TARGET_DELIVERIES:
            require(proxy.protocol.reuses >= count - 65535, "wire_identifier_reuse_not_observed")
        result["finished_deliveries"] = cursor.finishes
        result["elapsed_ms"] = (time.monotonic_ns() - started) / 1e6
        result["wire"] = proxy.summary()
        result["ledger"] = ledger.identity()
        result["event_counts"] = dict(cursor.counts)
        return result
    finally:
        try:
            await asyncio.wait_for(client.disconnect(), timeout=3)
        finally:
            try:
                if peer:
                    await asyncio.to_thread(peer.close)
            finally:
                try:
                    proxy.close()
                finally:
                    ledger.close()
                    result["wire"] = proxy.summary()


def verify_small_domain(output: str):
    name = "owner::pubsub::tests::the_complete_small_domain_counts_unknown_finish_and_unloaded_recovered_claims"
    require(f"test {name} ... ok" in output
            and "test result: ok. 1 passed; 0 failed;" in output,
            "small_domain_not_executed")


def verify_normal_bounds(evidence: dict, final_storage: dict, limit: int):
    """Explicit long-run receipt/quota evidence, independent of traffic count.

    `limit` is the receipt quota the broker announced when ready (8192 until
    09632cd0, decision 0051); every sample must persist that same quota.
    """
    samples = [window["storage"] for window in evidence["windows"]] + [final_storage]
    for sample in samples:
        require(int(sample["metadata"]["limit_receipt_slots"], 16) == limit, "receipt_limit_changed")
        require(sample["counts"].get("operations", 0) + sample["counts"].get("fences", 0) <= limit,
                "physical_receipt_limit_exceeded")
    floors = [max((int(row["consumed_through"], 16)
                   for row in sample["retirement"].get("receipt_origins", [])), default=0)
              for sample in samples]
    advances = sum(right > left for left, right in zip([0] + floors, floors))
    applied = evidence["event_counts"].get("receipt_collection_applied", 0)
    require(advances >= 4 and applied >= 5, "receipt_collection_not_observed")
    return {"sampled_nonzero_advances": advances, "applied_collection_facts": applied,
            "sampled_floors": floors, "unchanged_receipt_limit": limit}


def normal_long(binary: Path, case: Path, count=TARGET_DELIVERIES):
    broker = Broker(binary, case)
    try:
        ready = broker.ready()
        receipt_slots = ready["details"]["receipt_slots"]
        require(type(receipt_slots) is int and receipt_slots > 0, "receipt_quota_changed")
        result = {"criterion": "B" if count >= TARGET_DELIVERIES else "driver-smoke",
                  "status": "PASS", "ready": ready, "build": "normal",
                  "required_long_deliveries": TARGET_DELIVERIES,
                  "long_requirement_met": count >= TARGET_DELIVERIES}
        result["startup"] = [event for event in broker.events()
                             if event["kind"] in ("receipt_policy", "sqlite_configuration")]
        async def bounded():
            async with asyncio.timeout(RUN_TIMEOUT):
                return await numbered_deliveries(broker, case, count)
        result["deliveries"] = asyncio.run(bounded())
        final = drained(broker, case / "final")
        accounts_consistent(final)
        result["final_sql"] = storage_sample(broker)
        if count >= TARGET_DELIVERIES:
            result["receipt_collection"] = verify_normal_bounds(result["deliveries"], result["final_sql"],
                                                               receipt_slots)
        require(all(sample["storage"]["pid"] == broker.process.pid
                    and sample["storage"]["file_inode"] == broker.db.stat().st_ino
                    for sample in result["deliveries"]["windows"]), "normal_process_or_file_changed")
        result["stop_status"] = broker.stop()
        writer_available(broker.db)
        write_json(case / "observation.json", result)
        return result
    finally:
        broker.cleanup()


def reverse_clients(binary: Path, case: Path):
    """A separate short run inverts the two public implementations."""
    broker = Broker(binary, case)
    subscriber = None
    try:
        ready = broker.ready()
        topic, payload = "reception/pi-reverse", b"pi-reverse:00000001"
        subscriber = Client(broker, case, "pi-reverse-mqttium", "mqttium", "receive",
                            filters=(topic,), count=1, qos=1, present=False)
        subscriber.wait_event("subscription_ready")
        published = publisher(broker, case, "pi-reverse-paho", "paho", topic, payload, qos=1)
        received = subscriber.collect()
        messages = received["result"]["messages"]
        require(len(messages) == 1 and messages[0]["payload_hex"] == payload.hex()
                and messages[0]["qos"] == 1, "reverse_public_delivery_wrong")
        final = drained(broker, case)
        result = {"criterion": "B-reverse", "status": "PASS", "ready": ready,
                  "publisher": published, "recipient": received, "final_sql": final,
                  "stop_status": broker.stop()}
        writer_available(broker.db)
        write_json(case / "observation.json", result)
        return result
    finally:
        if subscriber:
            subscriber.cleanup()
        broker.cleanup()


def latest_sequence(broker):
    return max(int(event["seq"]) for event in broker.events())


def queued_publication(broker, *, after=-1, delivery=None):
    def find():
        for event in broker.events():
            if (int(event["seq"]) > after and event["kind"] == "frame_queued"
                    and event.get("details", {}).get("packet_kind") == "PUBLISH"
                    and (delivery is None or event["details"].get("delivery") == delivery)):
                return event
    return until(find, "outgoing_frame_fact_missing", ACTION_TIMEOUT)


def known_finish(broker, delivery, *, after=-1):
    def find():
        for event in broker.events():
            if (int(event["seq"]) > after and event["kind"] == "core_finish_observed"
                    and event["details"]["delivery"] == delivery):
                return event
    return until(find, "known_finish_missing", ACTION_TIMEOUT)


def require_live_assignment(broker, target, expected, case, code):
    state = durable(broker.db)
    write_json(case / f"{code}-state.json", state)
    candidates = [row for row in state["tables"]["outbound"] if row["target"] == target]
    require(candidates == [expected], code, "current outgoing assignment changed")
    accounts_consistent(state)
    return state


def uncertainty(binary: Path, case: Path, *, finish: bool):
    """Short real-SQL uncertainty, with no later ACK overtaking an earlier one."""
    broker = Broker(binary, case, test_control=True)
    result = {"criterion": "C-finish" if finish else "C-claim", "status": "PASS"}
    try:
        result["ready"] = broker.ready()
        with PubsubWire(broker.address, broker.observations, "uncertain-target") as target, \
                PubsubWire(broker.address, broker.observations, "uncertain-source") as source:
            target.connect("pi-uncertain-target", session_present=False, receive_maximum=2, keep_alive=0)
            target.subscribe(1, [("reception/pi-uncertain-a", 1), ("reception/pi-uncertain-b", 1),
                                 ("reception/pi-uncertain-c", 1)])
            source.connect("pi-uncertain-source", session_present=False, keep_alive=0)
            file = "hold-finish-result" if finish else "hold-claim-result"
            if not finish:
                (broker.control / file).touch(exist_ok=False)
            source.publish(1, "reception/pi-uncertain-a", b"uncertain-A", qos=1)
            if finish:
                first = target.next_publication()
                first_fact = queued_publication(broker)
                require(first.packet_id == 1, "first_identifier_not_one")
                (broker.control / file).touch(exist_ok=False)
                target.acknowledge(first)
            held = broker.wait_event("store_result_held")
            require(held.get("command_kind") == ("Finish" if finish else "Claim")
                    and held["details"]["outcome"] == "Committed", "wrong_outgoing_result_held")
            state = durable(broker.db)
            session = session_key(state, "pi-uncertain-target")
            if finish:
                require(state["counts"]["outbound"] == 0, "held_finish_not_committed")
            else:
                assigned = assignment(state, session)["row"]
                require(assigned["packet_id"] == 1 and assigned["claim"] == operation_hex(held["operation"]),
                        "held_claim_not_committed")
            write_json(case / "actual-committed-result-unknown.json", state)
            result["held"] = held
            source.publish(2, "reception/pi-uncertain-b", b"uncertain-B", qos=1)
            def second_assignment():
                current = durable(broker.db)
                rows = [row for row in current["tables"]["outbound"] if row["target"] == session]
                if not finish and len(rows) < 2:
                    return None
                return rows
            if finish:
                assigned_rows = until(second_assignment, "second_claim_not_discovered", ACTION_TIMEOUT)
                require({row["packet_id"] for row in assigned_rows} == {2}, "pi_freed_before_finish_known")
            else:
                # The product may conservatively suspend this destination at
                # its first unknown claim. Independent destinations must still
                # progress; any extra current claim must use another PI.
                current = durable(broker.db)
                assigned_rows = [row for row in current["tables"]["outbound"] if row["target"] == session]
                identifiers = [row["packet_id"] for row in assigned_rows]
                require(1 in identifiers and len(identifiers) == len(set(identifiers))
                        and set(identifiers) <= {1, 2}, "unknown_claim_identifier_reused")
                result["same_target_suspended_while_unknown"] = len(identifiers) == 1
            target.send(b"\xc0\x00")
            target.wait(0xD0)
            # A different destination retains an independent control/window.
            with PubsubWire(broker.address, broker.observations, "independent-target") as other:
                other.connect("pi-independent-target", session_present=False, keep_alive=0)
                other.subscribe(1, [("reception/pi-independent", 1)])
                source.publish(3, "reception/pi-independent", b"independent", qos=1)
                independent = other.next_publication()
                other.acknowledge(independent)
                result["independent_progress"] = independent.observation()
            release_after = latest_sequence(broker)
            (broker.control / file).unlink()
            result["resolved"] = wait_committed_resolution(broker, held["operation"], after=release_after,
                                                           timeout=15)
            if finish:
                known_finish(broker, first_fact["details"]["delivery"], after=release_after)
                second = target.next_publication()
                require(second.packet_id == 2 and second.payload == b"uncertain-B", "unknown_finish_slot_was_reused")
                source.publish(4, "reception/pi-uncertain-c", b"after-known-C", qos=1)
                third = target.next_publication()
                require(third.packet_id == 1 and third.payload == b"after-known-C" and not third.dup,
                        "known_finish_did_not_make_identifier_available")
                before = durable(broker.db)
                rows_before = [row for row in before["tables"]["outbound"] if row["target"] == session]
                target.publish(1, "reception/pi-inbound-only", b"same-integer-other-direction", qos=1)
                target.publish_qos0("reception/pi-inbound-only", b"qos0-no-wire-slot")
                target.send(b"\xc0\x00"); target.wait(0xD0)
                after = durable(broker.db)
                require([row for row in after["tables"]["outbound"] if row["target"] == session] == rows_before,
                        "incoming_packet_released_outgoing_identifier")
                # B was sent before C: terminal ACKs retain that wire order.
                target.acknowledge(second)
                target.acknowledge(third, reason=0x80)
                result["negative_puback_terminal_reason"] = 0x80
                result["publications"] = [first.observation(), second.observation(), third.observation()]
            else:
                received = [target.next_publication(timeout=15), target.next_publication(timeout=15)]
                require({publication.payload for publication in received} == {b"uncertain-A", b"uncertain-B"}
                        and {publication.packet_id for publication in received} == {1, 2},
                        "resolved_claim_occurrence_changed")
                for publication in received:
                    target.acknowledge(publication)
                result["publications"] = [publication.observation() for publication in received]
            drained(broker, case / "final")
        result["final_sql"] = storage_sample(broker)
        result["stop_status"] = broker.stop()
        writer_available(broker.db)
        write_json(case / "observation.json", result)
        return result
    finally:
        broker.cleanup()


def copied_ack(binary: Path, case: Path, *, no_target=False, takeover=False):
    """Replay a real already-associated copy; the original is never withheld."""
    broker = Broker(binary, case, test_control=True)
    result = {"criterion": "D-none" if no_target else "D-takeover" if takeover else "D-copy",
              "status": "PASS", "parameters": {"receipt_aging_commands": 128,
                                                    "takeovers": 10 if takeover else 0}}
    target = source = None
    try:
        result["ready"] = broker.ready()
        target = PubsubWire(broker.address, broker.observations, "copy-target")
        target.connect("pi-copy-target", session_present=False, receive_maximum=2, keep_alive=0)
        target.subscribe(1, [("reception/pi-copy", 1)])
        source = PubsubWire(broker.address, broker.observations, "copy-source")
        source.connect("pi-copy-source", session_present=False, keep_alive=0)
        (broker.control / "copy-next-puback-observation").touch(exist_ok=False)
        if no_target:
            target.send(puback_packet(1))
            copied = broker.wait_event("puback_observation_copied")
            require(copied["puback"]["target"] is None, "no_target_observation_not_reached")
        else:
            (broker.control / "hold-next-outgoing-written").touch(exist_ok=False)
            source.publish(1, "reception/pi-copy", b"occurrence-A", qos=1)
            first = target.next_publication()
            first_fact = queued_publication(broker)
            held = broker.wait_event("outgoing_written_held")
            require(held["details"]["effect"] == first_fact["details"]["effect"],
                    "wrong_written_callback_held")
            target.acknowledge(first)
            copied = broker.wait_event("puback_observation_copied")
            require(copied["puback"]["target"] is not None
                    and copied["puback"]["packet_id"] == first.packet_id,
                    "associated_ack_copy_not_reached")
            finished = known_finish(broker, first_fact["details"]["delivery"])
            until(lambda: durable(broker.db)["counts"]["outbound"] == 0, "first_finish_not_durable")
            # Age its authentic receipt out while its immutable saved facts
            # remain in the bounded test hook. No result is held unknown.
            for identifier in range(1, 129):
                source.subscribe(identifier, [("reception/pi-aging", identifier % 2)])
            aged = durable(broker.db)
            old_claim = ''.join(int(value).to_bytes(8, 'big').hex()
                                for value in first_fact["details"]["claim"].split('/'))
            require(not any(row["id"] == old_claim for row in aged["tables"]["operations"]),
                    "old_claim_receipt_not_collected")
            result.update(first_publish=first.observation(), first_fact=first_fact,
                          first_finish=finished, written_held=held, old_claim_receipt_collected=True)
        result["copied"] = copied
        if takeover:
            for _ in range(10):
                target.close()
                target = PubsubWire(broker.address, broker.observations, "takeover-target")
                target.connect("pi-copy-target", session_present=True, receive_maximum=2, keep_alive=0)
        before = latest_sequence(broker)
        source.publish(2, "reception/pi-copy", b"occurrence-B", qos=1)
        second = target.next_publication()
        second_fact = queued_publication(broker, after=before)
        require(second.packet_id == 1 and not second.dup and second.payload == b"occurrence-B",
                "finished_identifier_not_reused_as_new_claim")
        if not no_target:
            require(second_fact["details"]["claim"] != first_fact["details"]["claim"]
                    and second_fact["details"]["delivery"] != first_fact["details"]["delivery"],
                    "reused_identifier_kept_old_occurrence")
        state = durable(broker.db)
        session = session_key(state, "pi-copy-target")
        expected = assignment(state, session)["row"]
        (broker.control / "replay-copied-puback-observation").touch(exist_ok=False)
        replayed = broker.wait_event("puback_observation_replayed", after=before)
        require(replayed["puback"] == copied["puback"], "copied_observation_was_reassociated")
        def replay_outcome():
            for event in broker.events():
                if int(event["seq"]) <= int(replayed["seq"]):
                    continue
                if (event["kind"] == "command_submitted" and event.get("command_kind") == "Finish"
                        and event.get("details", {}).get("delivery") == second_fact["details"]["delivery"]):
                    write_json(case / "rebound-finish.json", event)
                    raise ReceiptFailure("observed_puback_rebound", "old copied observation submitted a Finish for B")
                if event["kind"] == "puback_ignored":
                    return event
        result["replay_ignored"] = until(replay_outcome, "replayed_puback_not_processed", ACTION_TIMEOUT)
        require_live_assignment(broker, session, expected, case, "observed_puback_rebound")
        if not no_target and not takeover:
            (broker.control / "release-outgoing-written").touch(exist_ok=False)
            released = broker.wait_event("outgoing_written_released", after=int(replayed["seq"]))
            require(released["details"]["effect"] == held["details"]["effect"], "wrong_written_released")
            (broker.control / "replay-last-outgoing-frame-result").touch(exist_ok=False)
            callback = broker.wait_event("outgoing_frame_result_replayed", after=int(released["seq"]))
            require(callback["details"]["effect"] == held["details"]["effect"], "old_callback_not_reached")
            (broker.control / "replay-last-finish-result").touch(exist_ok=False)
            old_result = broker.wait_event("finish_result_replayed", after=int(callback["seq"]))
            require(old_result["operation"] == finished["operation"], "old_finish_result_not_reached")
            target.send(b"\xc0\x00")
            target.wait(0xD0)
            require_live_assignment(broker, session, expected, case, "old_callback_released_new_occupant")
            result.update(written_released=released, old_callback=callback, old_finish_result=old_result)
        target.acknowledge(second)
        result["second_finish"] = known_finish(broker, second_fact["details"]["delivery"], after=before)
        result["second_fact"] = second_fact
        result["second_publish"] = second.observation()
        drained(broker, case / "final")
        target.close(); source.close()
        result["stop_status"] = broker.stop()
        writer_available(broker.db)
        write_json(case / "observation.json", result)
        return result
    finally:
        if target: target.close()
        if source: source.close()
        broker.cleanup()


def crash_delivery(binary: Path, case: Path, mode: str):
    point = {"claim": "claim.committed", "finish": "finish.committed"}.get(mode)
    broker = Broker(binary, case, pauses=(point,) if point else ())
    restarted = None
    target = source = None
    result = {"criterion": f"E-{mode}", "status": "PASS", "point": point}
    try:
        result["ready"] = broker.ready()
        target = PubsubWire(broker.address, broker.observations, "crash-target")
        target.connect("pi-crash-target", session_present=False, receive_maximum=1, keep_alive=0)
        target.subscribe(1, [("reception/pi-crash", 1)])
        source = PubsubWire(broker.address, broker.observations, "crash-source")
        source.connect("pi-crash-source", session_present=False, keep_alive=0)
        source.send(publish_packet("reception/pi-crash", b"crash-occurrence-A", 1, qos=2))
        if mode == "claim":
            result["hit"] = broker.wait_event("barrier_hit", point=point)
            target.no_publication(.05, code="publish_before_claim_known")
        else:
            first = target.next_publication()
            require(first.packet_id == 1 and not first.dup, "first_crash_exchange_invalid")
            result["first_publish"] = first.observation()
            if mode == "finish":
                target.acknowledge(first)
                result["hit"] = broker.wait_event("barrier_hit", point=point)
            if mode == "reuse":
                first_fact = queued_publication(broker)
                target.acknowledge(first)
                result["first_known_finish"] = known_finish(broker, first_fact["details"]["delivery"])
                source.wait(0x50, 1)
                source.send(pubrel_packet(1)); source.wait(0x70, 1)
                source.publish(2, "reception/pi-crash", b"reused-occurrence-B", qos=2)
                reused = target.next_publication()
                require(reused.packet_id == 1 and not reused.dup and reused.payload == b"reused-occurrence-B",
                        "new_claim_not_reused_before_crash")
                # The unacknowledged live claim must survive its own receipt
                # retirement; only its durable business record reserves PI1.
                for identifier in range(1, 129):
                    source.subscribe(identifier, [("reception/pi-crash-aging", identifier % 2)])
                result["reused_publish_before_crash"] = reused.observation()
        before = durable(broker.db)
        session = session_key(before, "pi-crash-target")
        if mode != "finish":
            saved = assignment(before, session)
            result["saved_assignment"] = saved
            if mode == "reuse":
                require(not any(row["id"] == saved["row"]["claim"] for row in before["tables"]["operations"]),
                        "live_claim_receipt_not_collected")
                result["live_claim_receipt_collected"] = True
        else:
            require(before["counts"]["outbound"] == before["counts"]["obligations"] == 0,
                    "finish_barrier_did_not_commit")
        write_json(case / "before-crash.json", before)
        inode = broker.db.stat().st_ino
        result["kill_status"] = broker.stop(killed=True)
        target.close(); source.close()
        writer_available(broker.db)
        restarted = Broker(binary, case / "restart", db=broker.db, label="restarted")
        result["restart_ready"] = restarted.ready()
        require(restarted.db.stat().st_ino == inode, "crash_replaced_database")
        target = PubsubWire(restarted.address, restarted.observations, "recovered-target")
        target.connect("pi-crash-target", session_present=True, receive_maximum=1, keep_alive=0)
        if mode == "finish":
            target.no_publication(.1, code="finished_delivery_resurrected")
        else:
            replay = target.next_publication()
            after = durable(restarted.db)
            require(assignment(after, session) == saved and replay.packet_id == 1 and replay.dup
                    and replay.payload == (b"reused-occurrence-B" if mode == "reuse" else b"crash-occurrence-A"),
                    "recovered_claim_or_identifier_changed")
            target.acknowledge(replay)
            result["retransmission"] = replay.observation()
            publication = saved["row"]["publication"]
            delivery = '/'.join(str(int(publication[offset:offset + 16], 16)) for offset in range(0, 64, 16))
            delivery += '/' + str(saved["row"]["idx"])
            result["recovered_finish"] = known_finish(restarted, delivery)
        source = PubsubWire(restarted.address, restarted.observations, "recovered-source")
        source.connect("pi-crash-source", session_present=True, keep_alive=0)
        if mode != "reuse":
            source.publish(1, "reception/pi-crash", b"crash-occurrence-A", qos=2, dup=True)
        until(lambda: durable(restarted.db)["counts"]["outbound"] == 0, "recovered_finish_missing")
        new_payload = b"after-reuse-C" if mode == "reuse" else b"new-occurrence-B"
        source.publish(3 if mode == "reuse" else 2, "reception/pi-crash", new_payload, qos=2)
        newer = target.next_publication()
        require(newer.packet_id == 1 and not newer.dup and newer.payload == new_payload,
                "new_occurrence_not_fresh_after_restart")
        target.acknowledge(newer)
        drained(restarted, case / "final")
        result["new_occurrence"] = newer.observation()
        result["restart_stop_status"] = restarted.stop()
        writer_available(broker.db)
        write_json(case / "observation.json", result)
        return result
    finally:
        if target: target.close()
        if source: source.close()
        broker.cleanup()
        if restarted: restarted.cleanup()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--binary-source-head")
    parser.add_argument("--case", choices=("B", "reverse", "smoke", "C-claim", "C-finish", "D-copy", "D-none", "D-takeover",
                                          "E-claim", "E-observed", "E-finish", "E-reuse"), default="B")
    parser.add_argument("--count", type=int)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    require(not any(args.out.iterdir()), "output_not_empty")
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    result = {"format": "mqttiumd.pi-system-reception", "schema_version": 1,
              "qualification": "system-test-only", "source_head": args.binary_source_head or head,
              "harness_source_head": head, "command": [sys.executable, *sys.argv],
              "binary": {"path": str(args.binary.resolve()),
                         "sha256": hashlib.sha256(args.binary.read_bytes()).hexdigest()}, "cases": []}
    try:
        count = args.count if args.count is not None else 128 if args.case == "smoke" else TARGET_DELIVERIES
        if args.case.startswith("C-"):
            case = uncertainty(args.binary.resolve(), args.out / args.case, finish=args.case == "C-finish")
        elif args.case.startswith("D-"):
            case = copied_ack(args.binary.resolve(), args.out / args.case,
                              no_target=args.case == "D-none", takeover=args.case == "D-takeover")
        elif args.case.startswith("E-"):
            case = crash_delivery(args.binary.resolve(), args.out / args.case, args.case[2:])
        elif args.case == "reverse":
            case = reverse_clients(args.binary.resolve(), args.out / args.case)
        else:
            require((args.case == "B" and count >= TARGET_DELIVERIES)
                    or (args.case == "smoke" and count < TARGET_DELIVERIES), "wrong_delivery_scope")
            case = normal_long(args.binary.resolve(), args.out / args.case, count)
        result["cases"].append(case)
        result["status"] = "PASS"
    except Exception as error:
        result["status"] = "FAIL"
        result["failure"] = {"code": getattr(error, "code", type(error).__name__), "detail": str(error)[:1024]}
    write_json(args.out / "receipt.json", result)
    print(json.dumps({"status": result["status"], "failure": result.get("failure"),
                      "receipt": str(args.out / "receipt.json")}))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
