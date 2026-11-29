# Opt-In PGO Build and `pgo-release` Gate

`tools/build_pgo_dist.sh` builds an opt-in profile-guided `dist` executable
(`-Cprofile-generate` -> manifest training -> `llvm-profdata merge` ->
`-Cprofile-use`) without touching `Cargo.toml`, `target/`, or the normal
`cargo build -p mqttiumd --profile dist --locked` build.

## Single Workload-Family Catalog (No Train/Gate Overlap)

`tools/perf_gate_shapes.json` (`pgo_families`) is the single definition of
workload families shared by both `tools/pgo/manifest.json` and
`tools/run_perf_gate_v2.py`:

- **Training families (`pgo_families.training`):** `pairs-q1`, `pairs-q0`,
  `fanout`, `log-fresh`, `mtls`, `qos0-bursts`, `qos2`.
- **Held-out gate families (`pgo_families.held_out`):** `idle-heavy`,
  `slow-sub`, `churn`, `mixed-payload`, `log-restart`.

Both `tools/build_pgo_dist.sh` (before Stage 1) and
`tools/run_perf_gate_v2.py --profile pgo-release` (before running any broker)
call `run_perf_gate_v2.validate_pgo_manifest()` and **fail closed** if:

- any family appears in both `pgo_families.training` and `pgo_families.held_out`,
- any training shape in `manifest.json` targets a held-out family or an
  undeclared family,
- any training command `argv` invokes a held-out matrix case (`slow-sub-*`,
  `churn-q1`, `mixed-256b-64k`) or `--idle-conns`, or
- any held-out family lacks a Tier-1 shape in `tools/perf_gate_shapes.json`.

## Why Training Includes Sub-Saturation Matched-Rate Shapes

A binary judged at matched production rates must be trained at matched
production rates, not only at saturation:

1. **Saturation profiles bias layout toward dense batching.** At offered rates
   of 200k–300k/s, I/O threads and the coordinator stay continuously runnable
   and drain large frame batches per wake-up. Branch weights and hot/cold block
   placement optimize for full-batch loops while treating `epoll_wait`,
   `Wake::wake`, `Link::notify`, `ReadyQueue`, and 1–2 frame turns as cold.
2. **Matched-rate traffic lives on the sleep/wake path.** Below saturation
   (where Gate v2 and the Mosquitto stop rule judge the broker), connections
   frequently drain to `EAGAIN`, park, and re-wake on small batches; in
   `x86-pgo-honest.md`, a saturation-only PGO build cut CPU/delivery by
   32–40% at saturation but only 6–13% at matched rates.
3. **Rates stay below instrumented saturation.** The Stage-1
   `-Cprofile-generate` binary runs roughly 2–3x slower than normal `dist` due
   to counter updates. The `T*b-*-matched` entries use offered rates (`3k–15k/s`
   pairs, `600 pub/s` 1:16 QoS 1 fan-out, `4k–6k/s` log) low enough that the
   instrumented Stage-1 binary stays genuinely sub-saturated on Atom, Pi, and
   Xeon, recording real branch frequencies for both partial-load and
   saturation paths (43% saturation weight, 57% sub-saturation weight).

## Building and Gating a PGO Binary (x86 Example)

From `mqttiumd/` on a clean, host-prepared x86 machine (`performance` governor,
disjoint broker/generator CPUs, `rustup component add llvm-tools` installed):

```bash
REV=$(git rev-parse HEAD)

# 1. Build the normal (non-PGO) dist binary of the same revision
cargo build -p mqttiumd --profile dist --locked

# 2. Build the opt-in PGO dist binary + provenance archive outside the repo
tools/build_pgo_dist.sh /var/tmp/pgo-out \
  --broker-cpus 0,1,2 --gen-cpus 4,5 --jobs "$(nproc)" --rebuild-check

# 3. Calibrate per-shape A/A noise on the normal binary for pgo-release shapes
python3 tools/run_perf_gate_v2.py \
  --host-class x86-atom --profile pgo-release --aa \
  --base target/dist/mqttiumd \
  --broker-cpus 0,1,2 --gen-cpus 4,5 --work-dir /var/tmp \
  --aa-out /var/tmp/pgo-out/aa-pgo-release.json

# 4. Gate PGO vs normal of the same revision on every held-out family
python3 tools/run_perf_gate_v2.py \
  --host-class x86-atom --profile pgo-release \
  --base target/dist/mqttiumd \
  --pgo-artifact-dir /var/tmp/pgo-out \
  --base-revision "$REV" \
  --aa-file /var/tmp/pgo-out/aa-pgo-release.json \
  --broker-cpus 0,1,2 --gen-cpus 4,5 --work-dir /var/tmp
```

`--profile pgo-release` enforces per held-out family/rate:
`pgo/normal <= 1.03` on CPU/delivery, no worse CO-free `p99` (`<= 1.05x` with
`0.20 ms` sub-ms jitter floor), one-sided Tier-2 capacity `>= 1.00x`, and
**fail-closed `INCONCLUSIVE`** (`eps_AA > 3%` or uncalibrated A/A exits `1`).

## Recorded Artifact Files

Alongside `/var/tmp/pgo-out/mqttiumd`, the build and gate leave:

- `PROVENANCE.json`, `toolchain.txt`, `merged.profdata`, `manifest.json`,
  `perf_gate_shapes.json`, `profiles/*.profdata`, `SHA256SUMS` (from
  `tools/build_pgo_dist.sh`).
- `GATE_RESULT.json` and `GATE_RESULT.md` (from `run_perf_gate_v2.py --profile
  pgo-release`), recording `profile_sha256`, `manifest_sha256`,
  `shapes_catalog_sha256`, `binary_sha256`, `base_binary_sha256`, `revision`,
  `base_revision`, `same_revision_verified`, `toolchain`, `families_checked`,
  and the full `gate_result` (`overall_status`, `exit_code`, per-cell verdicts,
  and `aa_noise`).
