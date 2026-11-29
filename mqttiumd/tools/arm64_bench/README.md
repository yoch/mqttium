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
```

The active load reference is Mosquitto 2.1.4. Its builder verifies the source
archive and builds the broker, client library and publisher. The frozen preview
uses 2.0.21. To replay that version with `tools/run_broker_load.py` or
`tools/run_progression_ab.py`, pass `2.0.21` to the builder and
`--reference-version 2.0.21` to the runner; supply the unpacked source
directory to `--reference`. The ARM64 tools above take the broker executable.

Generated JSON outputs and compiled binaries must stay outside the repository
(e.g. `/tmp/`) and are never committed.

## Open-Loop Protocol & Performance Gate v2

Both `arm64_bench.c` and `arm64_matrix_bench.c` implement a strict open-loop
protocol paired with `tools/run_perf_gate_v2.py` and
`tools/perf_gate_shapes.json`:

- **No silent skips:** Scheduled arrivals enter per-publisher / per-stream FIFO
  queues so `scheduled == submitted + dropped_by_window + dropped_failed`
  always holds; delayed sends are counted in `submitted_late`. Matrix expected
  deliveries and `loss_fast_pct` are computed from scheduled arrivals (with
  `expected_submitted_*` and `submit_loss_fast_pct` kept for post-drain checks).
- **Coordinated-omission-free latency + legacy column:** `deliv_ms` / `ack_ms`
  (and `deliv_fast_ms` / `ack_fast_ms`) report nearest-rank
  `[p50, p95, p99, p99.9]` from `scheduled_ns`; legacy from-submission timings
  stay alongside in `deliv_submit_ms` / `deliv_fast_submit_ms`.
- **Nanosecond pacing & 1-core headroom:** Drivers sleep via `epoll_pwait2` to
  the next scheduled event (no busy-spin) and report `schedule_lag_ms` and
  `generator_cpu_util` normalised against **one CPU core**.
- **Pre-drain CPU bracketing & warm-up exclusion:** `--warmup-ms` excludes
  warm-up traffic from statistics. `--sync-fd` emits `MEAS_START` after warm-up,
  `MEAS_END` before drain (so broker `/proc/<pid>/stat` and `window_deliveries`
  cover the exact same interval), and `DRAIN_END` after post-drain QoS 1
  reconciliation.
- **Idle-heavy shapes:** `--idle-conns N --keepalive S` maintains staggered
  keep-alive `PINGREQ`/`PINGRESP` traffic; gate windows must exceed one full
  keep-alive cycle (`40 s` for `keepalive=30s`).
- **What invalidates a Tier-1 matched-rate run:** Any pass with
  `generator_cpu_util > 0.70`, `schedule_lag_p99 > 2.0 ms`,
  `submitted < 0.99 * scheduled`, `dropped_by_window > 0`, incomplete QoS 1
  delivery/ACK reconciliation, refusals, disconnects, invalid packets, missed
  idle `PINGRESP`, or pre-run 1-min host load `> 0.50` is marked
  `"valid": false` with explicit `invalid_flags`/`invalid_reasons` and causes
  the cell to fail (`INVALID`). A per-shape A/A noise floor `eps_AA > 3%`
  marks the cell `INCONCLUSIVE` (never `PASS`; fails closed on `full`,
  `release`, `pgo-release`, and `stop-rule`).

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
```
