# ARM64 Load & Idle-Memory Benchmark Harness

Reproducible C/Python load generator and idle-memory harness used for
[report 0029](../../docs/reports/0029-lot5-lot6-arm64-performance-and-durability.md).

## Files

- `arm64_bench.c` — Zero-dependency C + OpenSSL (`epoll` + TLS 1.3 mTLS) MQTT 5
  load driver that accounts separately for `scheduled`, `submitted`,
  `acked_ok`, `acked_refused`, `ack_missing`, `received`,
  `delivered_after_drain`, `ack_no_deliv`, `duplicates`, `invalid`,
  `disconnects`, and publish-to-deliver / publish-to-ack latency percentiles
  (`p50`, `p95`, `p99`).
- `run_arm64_bench.py` — Single-group runner comparing `mqttiumd` and Mosquitto,
  recording the exact backing mount/filesystem (`findmnt`), DB/WAL/`.mlog` file
  sizes, broker command line, and Mosquitto config.
- `run_arm64_suite.py` — Full 59-scenario suite across Plain TCP, TLS 1.3 mTLS,
  256-connection concurrency, 64 KiB payloads (real disk backing), and a
  `tmpfs` (`/dev/shm`) backing control.
- `idle_rss_bench.py` — Idle connection footprint benchmark (`VmRSS`,
  `RssAnon`, `Private_Dirty`, `Pss`, thread count, FD count) for Plain TCP
  (0..768 connections) and TLS 1.3 mTLS (0..400 connections).
- `idle_thread_bench.py` — Idle broker cost per thread: for N idle clients
  (with or without a Will, Keep Alive K including 0, PINGREQ every K/2 s), CPU
  ms/s from `/proc/<pid>/task/<tid>/schedstat` and voluntary / involuntary
  context switches per second of each broker thread (named by `comm`), plus
  `/proc/<pid>/io` rates; storage modes, `--io-threads` and
  `--delivery-shards` passed through; targets interleaved; JSON lines out.
  The pairs and matrix runners record the same per-thread breakdown over
  their measured window as `broker_threads_window`.

- `compare_common.py`, `reconnect_wave.py`, `restart_recovery.py`,
  `disk_full.py`, `sub_rss_bench.py` — drivers of the comparison with
  Mosquitto (below).

## Comparing with Mosquitto

The load runners write Mosquitto's configuration themselves: `listener`,
`set_tcp_nodelay true`, `max_connections -1`, `max_inflight_messages` equal
to the window, `max_queued_messages 0`, `allow_anonymous true`,
`persistence false`, `log_type error`. Two options change it, and every row
records the configuration verbatim:

- `--mosquitto-conf-fragment FILE` (`run_ab_campaign.py`, `idle_rss_bench.py`,
  `idle_thread_bench.py` and the drivers below): the lines of FILE replace
  `persistence false`; `{run_dir}` stands for the run's own directory. For
  example `persistence true` / `autosave_interval 5` /
  `autosave_on_changes false` / `persistence_location {run_dir}/`, or
  `persistence false` / `plugin .../mosquitto_persist_sqlite.so` /
  `plugin_opt_db_file {run_dir}/mosquitto.sqlite3` / `plugin_opt_sync full`.
- `--mosquitto-queue unbounded|default`: `max_queued_messages 0` (the load
  runners' default, for throughput rows) or Mosquitto's own default of 1000
  (the drivers' default, for the rows about limits and slow consumers).

Mosquitto rows carry `mosquitto -h`, the binary's digest and the owning Debian
package (`dpkg -S`, `dpkg -s`); durable rows carry the device under the store
(model, I/O scheduler, rotational flag).

In `run_ab_campaign.py`, a target's own arguments follow the campaign's and
mqttiumd keeps the last `--io-threads`, so `--target io0=BIN,--io-threads,0`
runs the single-owner mode inside a campaign of `--io-threads 2`. The `--no-db`
of `--mode volatile` only stops the runner from adding its `--db`: a target's
`--db,{run_dir}/snap.sqlite,--snapshot-interval,5` is passed through, with a
fresh store per run.

`arm64_bench.c` drives QoS 2 both ways (PUBLISH, PUBREC, PUBREL, PUBCOMP) with
the pacing, window and accounting of QoS 1; a publication is acknowledged at
the end of its exchange (PUBCOMP, or a PUBREC that refuses).

The drivers below take `--target LABEL=EXECUTABLE[,ARG...]` (the label
`mosquitto` starts Mosquitto), `--mode` for mqttiumd, and write one JSON line
per run with the command line, the version or digest, the configuration and
the machine:

- `idle_thread_bench.py` measures any broker: a `mosquitto` target, or
  `--attach PID:PORT[:LABEL]` for a process already running (read, never
  signalled), with the per-thread method used for mqttiumd.
- `reconnect_wave.py`: N persistent sessions are cut (`--trigger cut`, a TCP
  close without DISCONNECT), disconnected, or the broker restarted, then all
  reconnect within `--spread-ms`; time to the last CONNACK, failures, sessions
  not found, broker CPU.
- `restart_recovery.py`: sessions with queued QoS 1 messages and retained
  messages, then SIGTERM or SIGKILL and a restart on the same store; time to
  the port, to ready, to the first queued delivery and to the last one, and what
  was lost.
- `disk_full.py`: QoS 1 load into a store on a small file system given with
  `--small-fs DIR` (never created by the tool; without it the row is
  `not run`), then a restart on the full store; acknowledgements, refusals,
  stalls and false acknowledgements.
- `sub_rss_bench.py`: memory per subscription, one connection with N
  subscriptions and N connections with one each.

## Reproduce

From `mqttiumd/`:

```bash
cargo build -p mqttiumd --profile dist --locked
sh tools/build-load-reference.sh /tmp/load-reference

# Full 59-scenario throughput & latency suite on real disk (e.g. /var/tmp on ext4)
python3 tools/arm64_bench/run_arm64_suite.py \
  --binary target/dist/mqttiumd \
  --mosquitto /tmp/load-reference/mosquitto-2.1.4/src/mosquitto \
  --work-dir /var/tmp \
  --out /tmp/arm64_suite_results.json

# Idle memory footprint per connection (Plain & mTLS)
python3 tools/arm64_bench/idle_rss_bench.py \
  --binary target/dist/mqttiumd \
  --mosquitto /tmp/load-reference/mosquitto-2.1.4/src/mosquitto \
  --out /tmp/idle_rss_results.json

# Idle cost per broker thread (two 60 s windows per broker, after 10 s)
python3 tools/arm64_bench/idle_thread_bench.py \
  --target head=target/dist/mqttiumd \
  --modes log,durable --counts 1,200 --wills off --keep-alives 0 \
  --out /tmp/idle_threads.jsonl
```

The active load reference is Mosquitto 2.1.4. Its builder verifies the source
archive and builds the broker, client library and publisher. The frozen preview
uses 2.0.21. To replay that version with `tools/run_broker_load.py` or
`tools/run_progression_ab.py`, pass `2.0.21` to the builder and
`--reference-version 2.0.21` to the runner; supply the unpacked source
directory to `--reference`. The ARM64 tools above take the broker executable.

Generated JSON outputs and compiled binaries must stay outside the repository
(e.g. `/tmp/`) and are never committed.

## Comparing builds over code layouts (`layout_ab.py`)

`run_ab_campaign.py` alternates single binaries. On a Cortex-A76 a single
linked binary is one draw of code layout: on `--io-threads 0` QoS 0 at
50 000/s, six relinks of the same commit spread the broker's CPU per
delivery over 4 % (interquartile range 1.8 %), more than the changes usually
under evaluation, while two runs of the same layout agree within about 1 %.
`instructions:u` per delivery does not move with layout (0.1 %).
`layout_ab.py` therefore compares distributions of layouts:

```bash
# Once per commit, from mqttiumd/ with the commit checked out (a build):
python3 tools/arm64_bench/layout_ab.py layouts --out-dir /var/tmp/layouts --name base
# ... check out the other commit ...
python3 tools/arm64_bench/layout_ab.py layouts --out-dir /var/tmp/layouts --name head

# The measurement (alone on the host):
python3 tools/arm64_bench/layout_ab.py run --io-threads 0 --cases 16:0:50000 \
  --side 'base=/var/tmp/layouts/base-s*' --side 'head=/var/tmp/layouts/head-s*' --out ab.jsonl
python3 tools/arm64_bench/layout_ab.py summary ab.jsonl
```

- `layouts` builds the `dist` broker once through `capture_link.sh`, a linker
  wrapper that keeps the final link, then links it again with the
  toolchain's `ld.lld` and `--shuffle-sections=.text.*=SEED` for each seed
  (default six). Each link takes seconds, with no recompilation. `PROVENANCE`
  records the commit, the `Compiling` line and the md5 of every layout.
- `run` plays layout k of every side in turn, alternating the order of the
  sides, under `setarch <arch> -R`. With `--io-threads 0` the broker is
  pinned to CPU 0; otherwise it gets 0,1,2, and the generator gets 3. Each
  run records `broker_threads_window`: the coordinator (the main thread)
  and the I/O threads appear separately. One more round per layout
  (`--counters extra`) counts `perf stat --per-thread` events, enabled and
  disabled at the driver's window marks, with user and kernel counts kept
  apart. Counting raises the counted threads' CPU (6.5 % in the case above),
  so the CPU figures come from the rounds without counters.
- `summary` prints, per case and metric, the median over layouts with its
  interquartile range and range. Metrics are per delivery: `total_us`,
  `coord_us`, `io_us`, `coord_insn_u`, `coord_cyc_k`, `io_bmiss_u` and so on.
  Each later side is then compared with the first: the difference of
  medians, the layout floor (the wider relative interquartile range), how
  many layouts move in the direction of the medians, and an exact rank-sum
  p-value. The verdict is `real` when at least ⌈5K/6⌉ layouts move that way,
  the interquartile ranges are disjoint, and p ≤ 0.05. It is
  `within the floor` when the difference is no larger than the floor, and
  `not resolved` otherwise (add layouts). `--per-run` gives the spread of
  repeated runs of one side (an A/A).

## Open-Loop Protocol & Performance Gate v2

Both `arm64_bench.c` and `arm64_matrix_bench.c` implement a strict open-loop
protocol paired with `tools/run_perf_gate_v2.py` and
`tools/perf_gate_shapes.json`:

- **No silent skips & falsifiable accounting:** Scheduled arrivals enter
  per-publisher FIFO queues (no cross-group slot diversion in matrix) with
  explicit slot dispositions:
  `scheduled == submitted + dropped_by_window + dropped_by_wbuf + dropped_failed + unreached_at_end`
  and `unclassified_slots == 0`. Delayed sends are counted in `submitted_late`.
- **Coordinated-omission-free latency + `+inf` undelivered tails:** `deliv_ms`
  / `ack_ms` (and `deliv_fast_ms` / `ack_fast_ms`) report nearest-rank
  `[p50, p95, p99, p99.9]` from `scheduled_ns` over **all scheduled** deliveries
  (undelivered messages count as `+inf`, emitted as JSON `null`, so QoS 0 drops
  cannot improve tail latency). Legacy from-submission timings stay alongside
  in `deliv_submit_ms` / `deliv_fast_submit_ms`. Matrix stamps receive times
  per packet and deduplicates per subscriber with a bitset.
- **Schema v2 & `--compat-0050`:** Every v2 row carries `"schema_version": 2`,
  distinct keys (`broker_cpu_window_s`, `generator_cpu_window_s`,
  `shortfall_pct`, `submit_loss_pct`), explicit `run_params`, and
  `effective_window_min/max` after CONNACK Receive Maximum clamping. Pass
  `--compat-0050` to reproduce report 0050 defaults (pairs window 64, matrix
  window 8 / large 4 / no CONNECT Receive Maximum, Mosquitto inflight 64, no
  warm-up). `--summary` refuses unversioned/mixed schemas, excludes invalid
  rows from medians/ranges, and flags cross-target effective window mismatches.
- **Nanosecond CPU & pacing:** Drivers sleep via `epoll_pwait2` (no busy-spin)
  and report `schedule_lag_ms` and 1-core `generator_cpu_util`. Runners sample
  broker CPU in nanoseconds via `clock_getcpuclockid(pid)` (fallback:
  `/proc/<pid>/task/*/schedstat`, then `/proc/<pid>/stat`) bracketed on
  `MEAS_START`..`MEAS_END` before drain, matching `window_deliveries`, with
  `DRAIN_END` after post-drain reconciliation.
- **Idle-heavy shapes:** `--idle-conns N --keepalive S` maintains staggered
  keep-alive `PINGREQ`/`PINGRESP` traffic; gate windows must exceed one full
  keep-alive cycle (`40 s` for `keepalive=30s`).
- **What invalidates a Tier-1 matched-rate run:** Any pass with
  `generator_cpu_util > 0.70`, `schedule_lag_p99 > 2.0 ms`,
  `submitted < 0.99 * scheduled`, `dropped_by_window > 0`,
  `dropped_by_wbuf > 0`, incomplete QoS 1 or QoS 0 delivery (above
  `--max-qos0-loss-pct`, default `0%`), `duplicates > 0`, refusals,
  disconnects, invalid packets, missed idle `PINGRESP`, `accounting_error`,
  `effective_window_mismatch`, or pre-run 1-min host load `> 0.50` is marked
  `"valid": false` and excluded from summaries / failed (`INVALID`) by the
  gate. Per-shape A/A noise `eps_AA > 3%` yields `INCONCLUSIVE` (never `PASS`;
  fails closed on `full`, `release`, `pgo-release`, and `stop-rule`).

Run the broker-free self-tests before benchmarking:

```bash
cc -O2 -Wall -Wextra tools/arm64_bench/arm64_bench.c -lssl -lcrypto -o /tmp/arm64_bench && /tmp/arm64_bench --selftest
gcc -O2 -Wall -Wextra tools/arm64_bench/arm64_matrix_bench.c -o /tmp/arm64_matrix_bench && /tmp/arm64_matrix_bench --selftest
python3 tools/test_perf_gate_v2.py -v
```

Run Gate v2 from `mqttiumd/`:

```bash
# 1. Calibrate per-shape A/A noise floor on the host
python3 tools/run_perf_gate_v2.py --host-class x86-atom --profile fast --aa \
  --base target/dist/mqttiumd --broker-cpus 0,1,2 --gen-cpus 4,5 \
  --aa-out /tmp/gate-v2-aa.json

# 2. Pre-merge gate (4 alternating passes, 4-pair sparse + 32-pair near-knee + 1 capacity ramp)
python3 tools/run_perf_gate_v2.py --host-class x86-atom --profile fast \
  --base /path/to/base/mqttiumd --cand /path/to/cand/mqttiumd \
  --aa-file /tmp/gate-v2-aa.json --broker-cpus 0,1,2 --gen-cpus 4,5 \
  --out-json /tmp/gate-v2-fast.json --out-md /tmp/gate-v2-fast.md

# 3. Mosquitto stop rule (<= 1.50x per comparable shape/rate/host, never aggregated)
python3 tools/run_perf_gate_v2.py --host-class x86-atom --profile stop-rule \
  --mosquitto /path/to/mosquitto --cand /path/to/pgo/mqttiumd --base /path/to/base/mqttiumd \
  --broker-cpus 0,1,2 --gen-cpus 4,5 --out-json /tmp/gate-v2-stop.json --out-md /tmp/gate-v2-stop.md

# 4. PGO build and release gate (see tools/pgo/README.md for full workflow)
python3 tools/run_perf_gate_v2.py --host-class x86-atom --profile pgo-release \
  --base target/dist/mqttiumd --pgo-artifact-dir /var/tmp/pgo-out \
  --base-revision "$(git rev-parse HEAD)" --aa-file /var/tmp/pgo-out/aa-pgo-release.json \
  --broker-cpus 0,1,2 --gen-cpus 4,5
```
