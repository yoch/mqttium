#!/usr/bin/env python3
"""Disk full: what a broker does when its store's file system fills under QoS 1 load.

This driver does NOT create the small file system: give one with `--small-fs DIR`
(a tmpfs with `size=` or a loop-mounted image, made beforehand by whoever may). Without
`--small-fs` every target gets a row with `"status": "not run"` and the driver exits 0.
A file system larger than `--max-fs-mib` is refused, so that a real disk is never filled;
`--allow-large-fs` lifts that only together with `--budget-mib` (stop after that many
MiB published: a dry run of the code path that does not fill anything).

Per target, in a fresh directory inside DIR (removed afterwards; the broker's log and
event journal stay outside DIR):

1. One persistent subscriber session (Session Expiry 3600) subscribes at QoS 1 and
   disconnects, so that every message must be kept in the store.
2. A publisher sends QoS 1 messages of `--payload` bytes at `--rate` per second with at
   most `--window` exchanges open, and records each acknowledgement and its reason code.
   Once a second: acknowledged, refused, open exchanges, free bytes, broker alive.
3. The load ends at the first of: the broker exits; no acknowledgement for `--stall-s`
   with exchanges open; `--refusals` refusals; `--after-full-s` after free space first
   fell below one payload; `--budget-mib` published; `--max-s`.
4. The broker is stopped (SIGTERM), started again on the same (still full) store, and the
   subscriber resumes its session: an acknowledged message that is not delivered then is a
   false acknowledgement (with Mosquitto `persistence false`, or before an autosave, the
   loss is the mode's own: the row records the mode and the fragment).

One JSON line per target: the outcome (`stopped`, `refusing`, `stalled`, `accepting`),
reason-code histogram, timeline, restart result and log tails, false acknowledgements,
the broker's metadata (command line, version or digest, Mosquitto configuration verbatim),
the machine, and the small file system's device and size.
"""

from __future__ import annotations

import argparse
import asyncio
import os
from pathlib import Path
import struct
import sys
import tempfile
import time

from compare_common import (
    Broker,
    Client,
    add_broker_args,
    common_meta,
    disk_info,
    parse_target,
    pin_self,
    remove_run_dir,
    write_row,
)


def free_bytes(path: Path) -> int:
    st = os.statvfs(path)
    return st.f_frsize * st.f_bavail


async def load(broker: Broker, run_dir: Path, args) -> dict:
    pub = Client("df-publisher")
    if await pub.connect(broker.port, clean_start=True) != 0:
        raise RuntimeError("publisher refused")
    body = b"y" * max(0, args.payload - 8)
    acked: set[int] = set()
    refused: dict[str, int] = {}
    open_: dict[int, float] = {}
    timeline: list[dict] = []
    last_ack = [time.monotonic()]
    seq = 0
    t0 = time.monotonic()
    full_since: float | None = None
    budget = args.budget_mib * 1024 * 1024 if args.budget_mib else None
    sent_bytes = 0
    end_reason = "max_s"
    next_sample = t0

    def done(k: int, fut: asyncio.Future) -> None:
        open_.pop(k, None)
        last_ack[0] = time.monotonic()
        if fut.cancelled() or fut.exception() is not None:
            return
        reason = fut.result()
        if reason < 0x80:
            acked.add(k)
        else:
            refused[f"{reason:#04x}"] = refused.get(f"{reason:#04x}", 0) + 1

    while True:
        now = time.monotonic()
        if now >= next_sample:
            free = free_bytes(run_dir)
            timeline.append(
                {
                    "t": round(now - t0, 3),
                    "acked": len(acked),
                    "refused": sum(refused.values()),
                    "open": len(open_),
                    "free_bytes": free,
                    "broker_alive": broker.alive(),
                }
            )
            next_sample += 1.0
            if full_since is None and free < args.payload:
                full_since = now
        if not broker.alive():
            end_reason = "broker_exited"
            break
        if pub.closed.is_set():
            end_reason = "publisher_closed"
            break
        if open_ and now - last_ack[0] > args.stall_s:
            end_reason = "stalled"
            break
        if sum(refused.values()) >= args.refusals:
            end_reason = "refusals"
            break
        if full_since is not None and now - full_since > args.after_full_s:
            end_reason = "after_full_s"
            break
        if budget is not None and sent_bytes >= budget:
            end_reason = "budget"
            break
        if now - t0 > args.max_s:
            break
        due = t0 + seq / args.rate
        if now < due or len(open_) >= args.window:
            await asyncio.sleep(min(0.005, max(0.0, due - now)) or 0.001)
            continue
        fut = pub.publish_nowait("df/load", struct.pack("!Q", seq) + body, qos=1)
        open_[seq] = now
        fut.add_done_callback(lambda f, k=seq: done(k, f))
        sent_bytes += args.payload
        seq += 1
        if seq % 64 == 0:
            await pub.drain()
    await asyncio.sleep(min(2.0, args.stall_s))  # late acknowledgements
    await pub.close()
    return {
        "end_reason": end_reason,
        "published": seq,
        "acked_set": acked,
        "refused": refused,
        "open_at_end": len(open_),
        "timeline": timeline,
        "full_after_s": round(full_since - t0, 3) if full_since is not None else None,
        "load_s": round(time.monotonic() - t0, 3),
    }


async def collect(broker: Broker, args) -> dict:
    got: dict[int, int] = {}
    last = [time.monotonic()]

    def on_message(topic: str, data: bytes, qos: int, retain: bool, dup: bool) -> None:
        k = struct.unpack("!Q", data[:8])[0]
        got[k] = got.get(k, 0) + 1
        last[0] = time.monotonic()

    sub = Client("df-subscriber", on_message)
    rc = await sub.connect(broker.port, clean_start=False, session_expiry=3600)
    t = time.monotonic()
    while time.monotonic() - t < args.collect_timeout and time.monotonic() - max(t, last[0]) < args.quiet_s:
        await asyncio.sleep(0.02)
    present = sub.session_present
    await sub.disconnect()
    return {"resume_connack": rc, "session_present": present, "delivered": got}


async def run_target(label, exe, target_args, args, small_fs: Path) -> dict:
    run_dir = Path(tempfile.mkdtemp(prefix=f"diskfull-{label}-", dir=small_fs))
    aux_dir = Path(tempfile.mkdtemp(prefix=f"diskfull-{label}-aux-", dir=args.work_dir))
    broker = Broker(label, exe, target_args, run_dir, args, aux_dir=aux_dir, max_connections=64)
    row = {
        **common_meta("disk_full", sys.argv),
        "status": "run",
        "target": label,
        "payload": args.payload,
        "rate": args.rate,
        "broker": broker.metadata(),
        "small_fs": disk_info(run_dir),
    }
    try:
        row["start"] = broker.start()
        sub = Client("df-subscriber")
        await sub.connect(broker.port, clean_start=True, session_expiry=3600)
        codes = await sub.subscribe([("df/load", 1)])
        await sub.disconnect()
        if codes[0] >= 0x80:
            raise RuntimeError(f"SUBACK {codes}")
        result = await load(broker, run_dir, args)
        acked = result.pop("acked_set")
        row.update(result)
        row["acked"] = len(acked)
        row["outcome"] = (
            "stopped"
            if result["end_reason"] == "broker_exited"
            else "refusing"
            if result["refused"]
            else "stalled"
            if result["end_reason"] == "stalled"
            else "accepting"
        )
        row["broker_rc_during_load"] = broker.proc.returncode if not broker.alive() else None
        row["log_tail_after_load"] = broker.log_tail()
        row["stop"] = broker.stop("term")
        try:
            row["restart"] = broker.start(timeout=args.start_timeout)
        except RuntimeError as exc:
            row["restart"] = {"failed": str(exc)[:2000]}
        if broker.alive():
            got = await collect(broker, args)
            delivered = set(got.pop("delivered"))
            row.update(got)
            row["delivered_after_restart"] = len(delivered & acked)
            row["false_acks"] = len(acked - delivered)
        row["log_tail_after_restart"] = broker.log_tail()
        row["valid"] = True
    except Exception as exc:  # noqa: BLE001 - recorded in the row
        row["error"] = f"{type(exc).__name__}: {exc}"
        row["broker_log_tail"] = broker.log_tail()
        row["valid"] = False
    finally:
        row["final_stop"] = broker.stop("term")
        remove_run_dir(run_dir)
        remove_run_dir(aux_dir)
    return row


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_broker_args(ap, default_mode="durable")
    ap.add_argument("--small-fs", default=None, help="an existing directory on a small file system")
    ap.add_argument("--max-fs-mib", type=int, default=1024, help="refuse a file system larger than this")
    ap.add_argument("--allow-large-fs", action="store_true", help="with --budget-mib: a dry run on any disk")
    ap.add_argument("--budget-mib", type=float, default=None, help="stop after publishing this many MiB")
    ap.add_argument("--payload", type=int, default=16384)
    ap.add_argument("--rate", type=float, default=500.0, help="messages per second offered")
    ap.add_argument("--window", type=int, default=8)
    ap.add_argument("--stall-s", type=float, default=10.0)
    ap.add_argument("--refusals", type=int, default=100)
    ap.add_argument("--after-full-s", type=float, default=10.0)
    ap.add_argument("--max-s", type=float, default=300.0)
    ap.add_argument("--start-timeout", type=float, default=60.0)
    ap.add_argument("--collect-timeout", type=float, default=60.0)
    ap.add_argument("--quiet-s", type=float, default=3.0)
    args = ap.parse_args()
    targets = [parse_target(t) for t in args.target]
    if args.small_fs is None:
        for label, exe, _ in targets:
            row = {
                **common_meta("disk_full", sys.argv),
                "status": "not run",
                "target": label,
                "executable": str(exe),
                "reason": "no --small-fs directory given (creating one needs root)",
            }
            write_row(args.out, row)
            print(f"{label:12s} not run: no --small-fs", flush=True)
        return 0
    small_fs = Path(args.small_fs)
    if not small_fs.is_dir():
        ap.error(f"--small-fs {small_fs} is not an existing directory")
    st = os.statvfs(small_fs)
    size_mib = st.f_frsize * st.f_blocks / 1024 / 1024
    if size_mib > args.max_fs_mib and not (args.allow_large_fs and args.budget_mib):
        ap.error(
            f"{small_fs} is on a {size_mib:.0f} MiB file system (> --max-fs-mib {args.max_fs_mib}); "
            "give a small file system, or --allow-large-fs with --budget-mib for a dry run"
        )
    pin_self(args.gen_cpus)
    failed = False
    for label, exe, extra in targets:
        row = asyncio.run(run_target(label, exe, extra, args, small_fs))
        write_row(args.out, row)
        failed |= not row.get("valid")
        print(
            f"{label:12s} {row.get('outcome')} ({row.get('end_reason')}): acked {row.get('acked')} "
            f"refused {row.get('refused')} published {row.get('published')} full after "
            f"{row.get('full_after_s')} s; restart {row.get('restart')}; false acks {row.get('false_acks')}"
            + (f" ERROR {row['error']}" if "error" in row else ""),
            flush=True,
        )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
