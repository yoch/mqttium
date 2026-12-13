#!/usr/bin/env python3
"""Memory per subscription, read the same way for every broker.

Two shapes, each on a fresh broker per target and repetition:

- `one-conn`: one MQTT 5 connection subscribes to distinct filters `subrss/<k>` at QoS 1,
  in steps up to each of `--counts`; the broker's memory is read at 0 and after each step.
- `many-conns`: for each of `--counts` N, N connections are opened (memory read), then each
  subscribes to one distinct filter (memory read again): the second difference is the
  memory of N subscriptions at a fixed number of connections.

Memory is read from `/proc/<pid>/status` (VmRSS, RssAnon) and `/proc/<pid>/smaps_rollup`
(Pss, Private_Dirty) after `--settle-s`, by the same function as `idle_rss_bench.py`.
Bytes per subscription are the slope against the reading before the subscriptions.
mqttiumd holds at most 16,384 subscriptions and 4,096 connections in all.

One JSON line per (target, shape, repetition), with the broker's metadata (command line,
version or digest, Mosquitto configuration verbatim) and the machine.

Self-test (well under a minute, both brokers):
  python3 tools/arm64_bench/sub_rss_bench.py --target mqttiumd=BIN --target mosquitto=/usr/sbin/mosquitto \\
      --counts 100,1000 --work-dir DIR --out subs.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
import sys

from compare_common import (
    Broker,
    Client,
    add_broker_args,
    common_meta,
    fresh_run_dir,
    parse_target,
    pin_self,
    raise_nofile,
    remove_run_dir,
    write_row,
)
from idle_rss_bench import proc_metrics


async def subscribe_many(client: Client, first: int, last: int, window: int) -> int:
    """Subscribes `subrss/<k>` for k in [first, last), one filter per SUBSCRIBE, `window` open."""
    refused = 0
    pending: list[asyncio.Future] = []
    for k in range(first, last):
        if len(pending) >= window:
            codes = await pending.pop(0)
            refused += sum(1 for c in codes if c >= 0x80)
        pending.append(asyncio.ensure_future(client.subscribe([(f"subrss/{k}", 1)])))
    for fut in pending:
        codes = await fut
        refused += sum(1 for c in codes if c >= 0x80)
    return refused


def reading(broker: Broker, label: str, **extra) -> dict:
    return {"step": label, **extra, **proc_metrics(broker.pid)}


def slope(after: dict, before: dict, n: int) -> dict:
    if n <= 0:
        return {}
    return {
        f"bytes_per_sub_{key[:-3]}": round((after[key] - before[key]) * 1024 / n)
        for key in ("vm_rss_kb", "rss_anon_kb", "pss_kb", "private_dirty_kb")
    }


async def one_conn(broker: Broker, counts: list[int], args) -> dict:
    await asyncio.sleep(args.settle_s)
    readings = [reading(broker, "start", subscriptions=0, connections=0)]
    c = Client("subrss-0")
    if await c.connect(broker.port, clean_start=True) != 0:
        raise RuntimeError("CONNACK refused")
    await asyncio.sleep(args.settle_s)
    base = reading(broker, "connected", subscriptions=0, connections=1)
    readings.append(base)
    done = refused = 0
    for n in counts:
        refused += await subscribe_many(c, done, n, args.window)
        done = n
        await asyncio.sleep(args.settle_s)
        r = reading(broker, "subscribed", subscriptions=n, connections=1, refused=refused)
        r.update(slope(r, base, n))
        readings.append(r)
    await c.disconnect()
    return {"readings": readings, "refused": refused}


async def many_conns(broker: Broker, n: int, args) -> dict:
    await asyncio.sleep(args.settle_s)
    readings = [reading(broker, "start", subscriptions=0, connections=0)]
    clients = [Client(f"subrss-{i}") for i in range(n)]
    sem = asyncio.Semaphore(args.batch)

    async def connect(c: Client) -> None:
        async with sem:
            if await c.connect(broker.port, clean_start=True) != 0:
                raise RuntimeError(f"CONNACK refused for {c.cid}")

    await asyncio.gather(*(connect(c) for c in clients))
    await asyncio.sleep(args.settle_s)
    base = reading(broker, "connected", subscriptions=0, connections=n)
    readings.append(base)

    async def subscribe(i: int, c: Client) -> int:
        async with sem:
            codes = await c.subscribe([(f"subrss/{i}", 1)])
            return sum(1 for code in codes if code >= 0x80)

    refused = sum(await asyncio.gather(*(subscribe(i, c) for i, c in enumerate(clients))))
    await asyncio.sleep(args.settle_s)
    r = reading(broker, "subscribed", subscriptions=n, connections=n, refused=refused)
    r.update(slope(r, base, n))
    readings.append(r)
    await asyncio.gather(*(c.disconnect() for c in clients))
    return {"readings": readings, "refused": refused}


async def run_once(label, exe, target_args, shape: str, n: int | None, counts: list[int], rep: int, args) -> dict:
    run_dir = fresh_run_dir(args.work_dir, f"subrss-{label}-")
    broker = Broker(label, exe, target_args, run_dir, args, max_connections=4096)
    row = {
        **common_meta("sub_rss_bench", sys.argv),
        "target": label,
        "rep": rep,
        "shape": shape,
        "broker": broker.metadata(),
    }
    try:
        row["start"] = broker.start()
        if shape == "one-conn":
            row["counts"] = counts
            row.update(await one_conn(broker, counts, args))
        else:
            row["connections"] = n
            row.update(await many_conns(broker, n, args))
        row["valid"] = broker.alive() and row["refused"] == 0
    except Exception as exc:  # noqa: BLE001 - recorded in the row
        row["error"] = f"{type(exc).__name__}: {exc}"
        row["broker_log_tail"] = broker.log_tail()
        row["valid"] = False
    finally:
        row["final_stop"] = broker.stop("term")
        remove_run_dir(run_dir)
    return row


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_broker_args(ap, default_mode="volatile")
    ap.add_argument(
        "--counts",
        default="1000,4000,16000",
        help="subscriptions (one-conn steps) and connections (many-conns runs), comma-separated",
    )
    ap.add_argument("--shapes", default="one-conn,many-conns")
    ap.add_argument("--many-max", type=int, default=4000, help="largest count used for many-conns")
    ap.add_argument("--window", type=int, default=64, help="open SUBSCRIBEs on the one connection")
    ap.add_argument("--batch", type=int, default=64, help="concurrent connects / subscribes for many-conns")
    ap.add_argument("--settle-s", type=float, default=0.5)
    ap.add_argument("--reps", type=int, default=1)
    args = ap.parse_args()
    targets = [parse_target(t) for t in args.target]
    counts = sorted(int(c) for c in args.counts.split(",") if c)
    shapes = [s for s in args.shapes.split(",") if s]
    if any(s not in ("one-conn", "many-conns") for s in shapes):
        ap.error("--shapes takes one-conn and many-conns")
    raise_nofile(2 * max(counts) + 256)
    pin_self(args.gen_cpus)
    failed = False
    for rep in range(args.reps):
        for shape in shapes:
            runs = [None] if shape == "one-conn" else [n for n in counts if n <= args.many_max]
            for n in runs:
                for label, exe, extra in targets if rep % 2 == 0 else targets[::-1]:
                    row = asyncio.run(run_once(label, exe, extra, shape, n, counts, rep, args))
                    write_row(args.out, row)
                    failed |= not row.get("valid")
                    last = row.get("readings", [{}])[-1]
                    print(
                        f"{label:12s} {shape:10s} n={n if n is not None else counts[-1]:6d} rep {rep}: "
                        f"VmRSS {last.get('vm_rss_kb')} kB, B/sub RSS {last.get('bytes_per_sub_vm_rss')} "
                        f"anon {last.get('bytes_per_sub_rss_anon')} refused {row.get('refused')}"
                        + (f" ERROR {row['error']}" if "error" in row else ""),
                        flush=True,
                    )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
