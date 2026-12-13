#!/usr/bin/env python3
"""Reconnect wave: N clients with persistent sessions come back together.

Per target and repetition, on a fresh broker and store:

1. Seed: N MQTT 5 clients connect (Clean Start 1, Session Expiry `--session-expiry`),
   each subscribes to its own topic at QoS 1, so that every session holds state.
2. Cut, by `--trigger`:
   - `cut`: every client drops its TCP connection at once without DISCONNECT (a network
     cut seen from the broker);
   - `disconnect`: every client sends DISCONNECT (session kept) and closes;
   - `restart`: the clients disconnect, then the broker is stopped (`--stop term` or
     `kill`) and started again on the same store (persistence needed: mqttiumd `log` or
     `durable`, a volatile snapshot, or a Mosquitto `--mosquitto-conf-fragment`).
3. Wave: all N reconnect (Clean Start 0) within `--spread-ms` (0 = all at once).
   Measured: time from the first CONNECT to the last CONNACK, CONNACK latency
   percentiles, failures (refused, closed, timed out), sessions not found
   (Session Present 0), broker CPU from the first CONNECT to the last CONNACK, and this
   driver's own CPU over the same span (a saturated driver is flagged).

One JSON line per run with the broker's metadata (command line, version or digest,
Mosquitto configuration verbatim), the machine and the store's device.

Self-test (well under a minute, both brokers):
  python3 tools/arm64_bench/reconnect_wave.py --target mqttiumd=BIN --target mosquitto=/usr/sbin/mosquitto \\
      --mode log --clients 50 --trigger cut --work-dir DIR --out wave.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
import errno
import resource
import selectors
import socket
import statistics
import sys
import time

from compare_common import (
    Broker,
    Client,
    add_broker_args,
    common_meta,
    connect_packet,
    disk_info,
    fresh_run_dir,
    parse_target,
    pin_self,
    raise_nofile,
    remove_run_dir,
    write_row,
)


def self_cpu() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return usage.ru_utime + usage.ru_stime


def pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, max(0, int(round(q * len(ordered) + 0.5)) - 1))], 6)


async def seed(port: int, n: int, args) -> list[Client]:
    clients = [Client(f"wave-{i}") for i in range(n)]
    sem = asyncio.Semaphore(args.batch)

    async def one(i: int, c: Client) -> None:
        async with sem:
            rc = await c.connect(
                port,
                clean_start=True,
                session_expiry=args.session_expiry,
                keep_alive=args.keep_alive,
                timeout=args.connect_timeout,
            )
            if rc != 0:
                raise RuntimeError(f"seed CONNACK {rc:#x} for {c.cid}")
            codes = await c.subscribe([(f"wave/{i}", 1)])
            if not codes or codes[0] >= 0x80:
                raise RuntimeError(f"seed SUBACK {codes} for {c.cid}")

    await asyncio.gather(*(one(i, c) for i, c in enumerate(clients)))
    return clients


def wave(port: int, n: int, args, broker: Broker) -> dict:
    """All N reconnect (Clean Start 0): non-blocking sockets on one epoll loop, which costs
    this driver far less CPU per client than asyncio streams. Broker and driver CPU are
    read at the first CONNECT and again when the last client has its answer."""
    sel = selectors.DefaultSelector()
    packets = [
        connect_packet(f"wave-{i}", clean_start=False, session_expiry=args.session_expiry, keep_alive=args.keep_alive)
        for i in range(n)
    ]
    socks: list[socket.socket | None] = [None] * n
    started = [0.0] * n
    bufs = [b""] * n
    results: list[tuple[str, float | None, bool]] = [("pending", None, False)] * n
    ends: list[float] = []
    remaining = n
    nxt = 0
    spread = args.spread_ms / 1000.0
    start = time.monotonic()
    cpu0, self0 = broker.cpu_seconds(), self_cpu()
    cpu1 = self1 = None
    next_scan = start

    def finish(i: int, kind: str, sp: bool = False) -> None:
        nonlocal remaining
        if results[i][0] != "pending":
            return
        now = time.monotonic()
        ok = kind == "ok"
        results[i] = (kind, now - started[i] if ok else None, sp)
        if kind == "ok" or kind.startswith("connack_"):
            ends.append(now)
        sock = socks[i]
        if sock is not None:
            try:
                sel.unregister(sock)
            except (KeyError, ValueError):
                pass
        remaining -= 1

    while remaining:
        now = time.monotonic()
        while nxt < n and (not spread or n == 1 or now >= start + spread * nxt / (n - 1)):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.setblocking(False)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            socks[nxt] = s
            started[nxt] = time.monotonic()
            err = s.connect_ex(("127.0.0.1", port))
            if err not in (0, errno.EINPROGRESS):
                finish(nxt, "refused_tcp")
            else:
                sel.register(s, selectors.EVENT_WRITE, nxt)
            nxt += 1
        timeout = 0.05 if nxt == n else max(0.0, min(0.05, start + spread * nxt / (n - 1) - time.monotonic()))
        for key, events in sel.select(timeout):
            i = key.data
            s = socks[i]
            if events & selectors.EVENT_WRITE and key.events == selectors.EVENT_WRITE:
                if s.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR):
                    finish(i, "refused_tcp")
                    continue
                s.send(packets[i])
                sel.modify(s, selectors.EVENT_READ, i)
                continue
            try:
                data = s.recv(256)
            except OSError:
                data = b""
            if not data:
                finish(i, "closed")
                continue
            bufs[i] += data
            buf = bufs[i]
            if len(buf) >= 4 and buf[0] == 0x20 and len(buf) >= 2 + buf[1]:
                reason = buf[3]
                finish(i, "ok" if reason == 0 else f"connack_{reason:#04x}", bool(buf[2] & 1))
            elif buf[0] != 0x20:
                finish(i, f"unexpected_{buf[0]:#04x}")
        now = time.monotonic()
        if now >= next_scan:
            next_scan = now + 0.1
            for i in range(nxt):
                if results[i][0] == "pending" and now - started[i] > args.connect_timeout:
                    finish(i, "timeout")
        if not remaining and cpu1 is None:
            cpu1, self1 = broker.cpu_seconds(), self_cpu()
    span = (max(ends) - start) if ends else None
    outcome: dict[str, int] = {}
    for kind, _, _ in results:
        outcome[kind] = outcome.get(kind, 0) + 1
    latencies = [lat for kind, lat, _ in results if kind == "ok" and lat is not None]
    row = {
        "connected": outcome.get("ok", 0),
        "outcomes": outcome,
        "failures": n - outcome.get("ok", 0),
        "session_present": sum(1 for kind, _, sp in results if kind == "ok" and sp),
        "session_lost": sum(1 for kind, _, sp in results if kind == "ok" and not sp),
        "first_connect_to_last_connack_s": round(span, 6) if span is not None else None,
        "connack_latency_s": {
            "p50": pct(latencies, 0.50),
            "p95": pct(latencies, 0.95),
            "p99": pct(latencies, 0.99),
            "max": round(max(latencies), 6) if latencies else None,
            "mean": round(statistics.fmean(latencies), 6) if latencies else None,
        },
        # From the first CONNECT to the last answer (the wave's closes come after).
        "broker_cpu_s": round(cpu1 - cpu0, 6),
        "driver_cpu_s": round(self1 - self0, 6),
    }
    row["driver_saturated"] = row["driver_cpu_s"] > 0.9 * max(time.monotonic() - start if span is None else span, 1e-9)
    sel.close()
    for s in socks:
        if s is not None:
            s.close()
    return row


async def run_once(label, exe, target_args, rep: int, args) -> dict:
    run_dir = fresh_run_dir(args.work_dir, f"wave-{label}-")
    broker = Broker(label, exe, target_args, run_dir, args, max_connections=min(4096, args.clients + 64))
    row = {
        **common_meta("reconnect_wave", sys.argv),
        "target": label,
        "rep": rep,
        "trigger": args.trigger,
        "clients": args.clients,
        "spread_ms": args.spread_ms,
        "session_expiry": args.session_expiry,
        "broker": broker.metadata(),
        "store_disk": disk_info(run_dir),
    }
    try:
        row["start"] = broker.start()
        clients = await seed(broker.port, args.clients, args)
        if args.trigger == "cut":
            for c in clients:
                c.abort()
            await asyncio.gather(*(c.close() for c in clients))
        else:
            await asyncio.gather(*(c.disconnect() for c in clients))
        if args.trigger == "restart":
            await asyncio.sleep(args.settle_s)
            row["stop"] = broker.stop(args.stop)
            row["restart"] = broker.start()
        elif args.settle_s:
            await asyncio.sleep(args.settle_s)
        row.update(wave(broker.port, args.clients, args, broker))
        row["broker_alive"] = broker.alive()
        row["valid"] = row["broker_alive"] and not row["driver_saturated"]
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
    add_broker_args(ap, default_mode="log")
    ap.add_argument("--clients", type=int, default=1000)
    ap.add_argument("--trigger", choices=("cut", "disconnect", "restart"), default="cut")
    ap.add_argument("--stop", choices=("term", "kill"), default="term", help="how --trigger restart stops")
    ap.add_argument("--spread-ms", type=float, default=0.0, help="reconnects spread over this window")
    ap.add_argument("--session-expiry", type=int, default=3600)
    ap.add_argument("--keep-alive", type=int, default=60)
    ap.add_argument("--connect-timeout", type=float, default=15.0)
    ap.add_argument("--batch", type=int, default=64, help="concurrent connects while seeding")
    ap.add_argument("--settle-s", type=float, default=0.5, help="pause between the cut and the wave")
    ap.add_argument("--reps", type=int, default=1)
    args = ap.parse_args()
    targets = [parse_target(t) for t in args.target]
    raise_nofile(2 * args.clients + 256)
    pin_self(args.gen_cpus)
    failed = False
    for rep in range(args.reps):
        for label, exe, extra in targets if rep % 2 == 0 else targets[::-1]:
            row = asyncio.run(run_once(label, exe, extra, rep, args))
            write_row(args.out, row)
            failed |= not row.get("valid")
            print(
                f"{label:12s} rep {rep} {args.trigger}: connected {row.get('connected')}/{args.clients} "
                f"last CONNACK {row.get('first_connect_to_last_connack_s')} s, failures {row.get('outcomes')}, "
                f"session lost {row.get('session_lost')}, broker CPU {row.get('broker_cpu_s')} s"
                + (f" ERROR {row['error']}" if "error" in row else ""),
                flush=True,
            )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
