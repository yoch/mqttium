#!/usr/bin/env python3
"""Restart and recovery: how long a broker takes to come back, and what it lost.

Per target, stop kind (`--stops term,kill`) and repetition, on a fresh broker and store:

1. Seed: `--sessions` S MQTT 5 clients connect (Clean Start 1, Session Expiry 3600),
   subscribe to their own topic at QoS 1 and disconnect (sessions kept). A publisher
   then sends `--queued` Q QoS 1 messages to each session's topic (window 8) and
   `--retained` R retained QoS 1 messages to distinct topics; only messages the broker
   acknowledged with a success code count as "acknowledged".
2. After `--settle-s`, the broker is stopped by SIGTERM (waiting for its exit) or SIGKILL.
3. It is started again on the same store. Measured from that exec: the port answering;
   ready (mqttiumd's `ready` event; Mosquitto: the port answering); the first CONNACK of
   session 0 resuming (Clean Start 0) and its first queued delivery; then every session
   resumes (`--batch` at a time) and the time until the last expected message arrived.
4. Then a fresh client subscribes to the retained topics.

Recorded: acknowledged against received for queued and retained messages (lost =
acknowledged and never delivered after the restart), duplicates, sessions not found
(Session Present 0), the exit code and time of the stop, all times above, and the
broker's metadata (command line, version or digest, Mosquitto configuration verbatim),
the machine and the store's device.

Pairings (the mode and fragment decide what persists): mqttiumd `--mode durable` or `log`
against Mosquitto with a `--mosquitto-conf-fragment` naming the persist_sqlite plugin;
mqttiumd `--mode volatile` with a target `--db,{run_dir}/snap.sqlite,--snapshot-interval,N`
against Mosquitto `persistence true` / `autosave_interval N` / `persistence_location {run_dir}/`.
mqttiumd keeps at most 65,536 queued references: keep S x Q below that.

Self-test (well under a minute, both brokers):
  python3 tools/arm64_bench/restart_recovery.py --target mqttiumd=BIN --target mosquitto=/usr/sbin/mosquitto \\
      --mode durable --mosquitto-conf-fragment persist.conf --sessions 10 --queued 5 --retained 10 \\
      --work-dir DIR --out restart.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
import struct
import sys
import time

from compare_common import (
    Broker,
    Client,
    add_broker_args,
    common_meta,
    disk_info,
    fresh_run_dir,
    parse_target,
    pin_self,
    publish_window,
    raise_nofile,
    remove_run_dir,
    write_row,
)


def payload(session: int, k: int, size: int) -> bytes:
    head = struct.pack("!II", session, k)
    return head + b"x" * max(0, size - len(head))


async def seed(broker: Broker, args) -> dict:
    sem = asyncio.Semaphore(args.batch)

    async def one(i: int) -> None:
        async with sem:
            c = Client(f"rr-{i}")
            rc = await c.connect(broker.port, clean_start=True, session_expiry=3600)
            if rc != 0:
                raise RuntimeError(f"seed CONNACK {rc:#x}")
            codes = await c.subscribe([(f"rr/q/{i}", 1)])
            if codes[0] >= 0x80:
                raise RuntimeError(f"seed SUBACK {codes}")
            await c.disconnect()

    await asyncio.gather(*(one(i) for i in range(args.sessions)))
    pub = Client("rr-publisher")
    if await pub.connect(broker.port, clean_start=True) != 0:
        raise RuntimeError("publisher refused")
    items = [(f"rr/q/{i}", payload(i, k, args.payload)) for k in range(args.queued) for i in range(args.sessions)]
    reasons = await publish_window(pub, items, qos=1, window=args.window)
    acked = {
        (i, k)
        for (topic, data), r in zip(items, reasons, strict=True)
        if r < 0x80
        for i, k in [struct.unpack("!II", data[:8])]
    }
    refused: dict[str, int] = {}
    for r in reasons:
        if r >= 0x80:
            refused[f"{r:#04x}"] = refused.get(f"{r:#04x}", 0) + 1
    ret_items = [(f"rr/ret/{j}", payload(j, 0, args.payload)) for j in range(args.retained)]
    ret_reasons = await publish_window(pub, ret_items, qos=1, window=args.window, retain=True)
    await pub.disconnect()
    return {"acked": acked, "refused": refused, "retained_acked": {j for j, r in enumerate(ret_reasons) if r < 0x80}}


async def resume(broker: Broker, args, expected: set[tuple[int, int]]) -> dict:
    """Session 0 first (its CONNACK and first delivery), then every other session."""
    got: dict[tuple[int, int], int] = {}
    t0 = broker.started_at
    marks: dict[str, float] = {}
    last_new = [time.monotonic()]

    def on_message(topic: str, data: bytes, qos: int, retain: bool, dup: bool) -> None:
        key = struct.unpack("!II", data[:8])
        got[key] = got.get(key, 0) + 1
        now = time.monotonic()
        last_new[0] = now
        marks.setdefault("first_delivery_s", now - t0)
        if key[0] == 0:
            marks.setdefault("session0_first_delivery_s", now - t0)
        if expected and expected <= got.keys():
            marks.setdefault("all_expected_s", now - t0)

    clients: list[Client] = []
    present = lost = 0

    async def one(i: int, sem: asyncio.Semaphore | None) -> None:
        nonlocal present, lost
        c = Client(f"rr-{i}", on_message)
        clients.append(c)
        if sem is None:
            rc = await c.connect(broker.port, clean_start=False, session_expiry=3600)
        else:
            async with sem:
                rc = await c.connect(broker.port, clean_start=False, session_expiry=3600)
        if i == 0:
            marks["session0_connack_s"] = time.monotonic() - t0
        if rc != 0:
            raise RuntimeError(f"resume CONNACK {rc:#x} for rr-{i}")
        if c.session_present:
            present += 1
        else:
            lost += 1

    await one(0, None)
    sem = asyncio.Semaphore(args.batch)
    await asyncio.gather(*(one(i, sem) for i in range(1, args.sessions)))
    marks["all_resumed_s"] = time.monotonic() - t0
    deadline = time.monotonic() + args.collect_timeout
    while time.monotonic() < deadline:
        if expected and expected <= got.keys():
            break
        if time.monotonic() - last_new[0] > args.quiet_s:
            break
        await asyncio.sleep(0.01)
    await asyncio.gather(*(c.disconnect() for c in clients))
    delivered = set(got)
    return {
        "times_from_exec_s": {k: round(v, 6) for k, v in marks.items()},
        "sessions_present": present,
        "sessions_lost": lost,
        "queued_delivered": len(delivered & expected),
        "queued_lost": len(expected - delivered),
        "queued_unexpected": len(delivered - expected),
        "duplicates": sum(n - 1 for n in got.values()),
    }


async def retained_check(broker: Broker, args, expected: set[int]) -> dict:
    got: dict[int, int] = {}
    last = [time.monotonic()]

    def on_message(topic: str, data: bytes, qos: int, retain: bool, dup: bool) -> None:
        if retain:
            j = struct.unpack("!I", data[:4])[0]
            got[j] = got.get(j, 0) + 1
            last[0] = time.monotonic()

    c = Client("rr-retained-reader", on_message)
    await c.connect(broker.port, clean_start=True)
    t = time.monotonic()
    await c.subscribe([("rr/ret/#", 1)])
    while time.monotonic() - t < args.collect_timeout:
        if expected <= got.keys() or time.monotonic() - max(last[0], t) > args.quiet_s:
            break
        await asyncio.sleep(0.01)
    await c.disconnect()
    return {"retained_delivered": len(expected & got.keys()), "retained_lost": len(expected - got.keys())}


async def run_once(label, exe, target_args, stop: str, rep: int, args) -> dict:
    run_dir = fresh_run_dir(args.work_dir, f"restart-{label}-")
    broker = Broker(label, exe, target_args, run_dir, args, max_connections=min(4096, args.sessions + 64))
    row = {
        **common_meta("restart_recovery", sys.argv),
        "target": label,
        "rep": rep,
        "stop_kind": stop,
        "sessions": args.sessions,
        "queued_per_session": args.queued,
        "retained": args.retained,
        "payload": args.payload,
        "settle_s": args.settle_s,
        "broker": broker.metadata(),
        "store_disk": disk_info(run_dir),
    }
    try:
        row["first_start"] = broker.start()
        seeded = await seed(broker, args)
        row["queued_acked"] = len(seeded["acked"])
        row["queued_refused"] = seeded["refused"]
        row["retained_acked"] = len(seeded["retained_acked"])
        await asyncio.sleep(args.settle_s)
        row["stop"] = broker.stop(stop)
        row["restart"] = broker.start(timeout=args.start_timeout)
        row.update(await resume(broker, args, seeded["acked"]))
        row.update(await retained_check(broker, args, seeded["retained_acked"]))
        row["broker_alive"] = broker.alive()
        row["valid"] = True
    except Exception as exc:  # noqa: BLE001 - recorded in the row, the campaign goes on
        row["error"] = f"{type(exc).__name__}: {exc}"
        row["broker_log_tail"] = broker.log_tail()
        row["valid"] = False
    finally:
        row["final_stop"] = broker.stop("term")
        remove_run_dir(run_dir)
    return row


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_broker_args(ap, default_mode="durable")
    ap.add_argument("--sessions", type=int, default=100)
    ap.add_argument("--queued", type=int, default=100, help="QoS 1 messages queued per session")
    ap.add_argument("--retained", type=int, default=100)
    ap.add_argument("--payload", type=int, default=64)
    ap.add_argument("--window", type=int, default=8, help="publisher's open QoS 1 exchanges")
    ap.add_argument("--stops", default="term,kill", help="comma-separated: term, kill")
    ap.add_argument("--settle-s", type=float, default=0.0, help="pause between the last acknowledgement and the stop")
    ap.add_argument("--batch", type=int, default=64, help="concurrent connects when seeding and resuming")
    ap.add_argument("--start-timeout", type=float, default=120.0)
    ap.add_argument("--collect-timeout", type=float, default=60.0)
    ap.add_argument("--quiet-s", type=float, default=3.0, help="collection ends after this long without a message")
    ap.add_argument("--reps", type=int, default=1)
    args = ap.parse_args()
    targets = [parse_target(t) for t in args.target]
    stops = [s for s in args.stops.split(",") if s]
    if any(s not in ("term", "kill") for s in stops):
        ap.error("--stops takes term and kill")
    raise_nofile(2 * args.sessions + 256)
    pin_self(args.gen_cpus)
    failed = False
    for rep in range(args.reps):
        for stop in stops:
            for label, exe, extra in targets if rep % 2 == 0 else targets[::-1]:
                row = asyncio.run(run_once(label, exe, extra, stop, rep, args))
                write_row(args.out, row)
                failed |= not row.get("valid")
                times = row.get("times_from_exec_s", {})
                print(
                    f"{label:12s} {stop:4s} rep {rep}: port {row.get('restart', {}).get('port_s')} s "
                    f"ready {row.get('restart', {}).get('ready_s')} s first delivery "
                    f"{times.get('session0_first_delivery_s')} s all {times.get('all_expected_s')} s; "
                    f"queued lost {row.get('queued_lost')}/{row.get('queued_acked')} retained lost "
                    f"{row.get('retained_lost')}/{row.get('retained_acked')} sessions lost "
                    f"{row.get('sessions_lost')} dup {row.get('duplicates')}"
                    + (f" ERROR {row['error']}" if "error" in row else ""),
                    flush=True,
                )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
