# Linker symbol ordering: an experiment (measurement only)

These scripts build a linker symbol-ordering list from a profile and link
binaries with it, so that a contiguous hot set can be compared against
shuffled layouts with `layout_ab.py`. They do not change how the product is
built: `cargo build -p mqttiumd --profile dist` still links with the system
`cc` and its default linker (GNU `ld`), with no ordering.

## Scripts

- `profile.py OUTDIR GLOB CELL...` (alone on the host): per cell
  (`IO:PAIRS:QOS:RATE[:tls]`), runs every layout of `GLOB` once and picks the
  median layout by CPU per delivery. Then it runs `perf record` on that
  layout's coordinator thread (the main thread), over the driver's window. It
  records user-mode `cpu_cycles`, `l1i_cache_refill` and `stall_frontend`.
- `order.py --out ORDER DATA...`: keeps only the samples in the broker binary.
  The heat of a symbol is the mean over cells of max(cycle share, L1I-refill
  share). The hot set is every symbol with a heat of at least 0.02 %
  (`--max N` keeps only the N hottest). Callers are grouped with their
  callees by C3 call-chain clustering over static call edges (from
  `llvm-objdump`; the `llvm-tools` component is needed), merging up to one
  16 KiB page. The clusters are then sorted by density. It writes the mangled
  list and a readable `ORDER.txt` with ranks, heats, sizes and cumulative
  sizes.
- `link.py CAPTURE ORDER NAME SEEDS OUTDIR`: links a `layout_ab.py layouts`
  capture again with the toolchain's `ld.lld`, adding
  `--shuffle-sections=.text.*=SEED` and `--symbol-ordering-file=ORDER`. lld
  shuffles first, then sorts stably by the ordering priority. The listed
  sections therefore come first, in list order, and the rest keep the
  shuffled order. The script checks this with `llvm-nm` for every binary:
  the listed symbols sit at the start of `.text`, in list order, identical
  across seeds, and the binaries are distinct.

The ordered binaries are then measured like any other side:
`layout_ab.py run --side 'shuffled=…-s*' --side 'ordered=…-s*'`.

## Result on the Cortex-A76 host (lot 16, commit `f68d8022`)

The list was built from the three cells io0 QoS 0 16:0:50000, io0 QoS 1
16:1:25000 and io2 QoS 1 16:1:25000. It holds 259 symbols, 441 KiB of a
5.5 MiB `.text`. K = 8 seeds per side. "Ordered" means the same 8 seeds, with
only the hot set placed first. CPU is µs per delivery from rounds without
counters; cycles come from one counting round per layout.

| cell | shuffled | ordered | d990dd00 | ordered vs shuffled |
|---|---|---|---|---|
| io0 QoS 1 25 000/s | 35.24 | 34.65 | 33.88 | −1.6 to −2.0 %, real in 4 of 4 windows |
| io2 QoS 1 25 000/s | 43.95 | 43.64 | 43.67 | −0.7 %, real |
| io0 QoS 0 50 000/s | 15.34 | 15.31 | 14.47 | −0.2 to −2.5 %, never resolved |

- Mechanism, in every cell: coordinator L1I-TLB refills fall to 30–36 % of
  their shuffled level (QoS 1: 466 → 141 per delivery). Front-end stall
  cycles fall 9–12 % and user cycles 3–5 %, all real.
- io0 QoS 0: user cycles fall 5 % (real, 8/8), but the CPU per delivery
  varies by about 5 % from run to run (the kernel side). Three runs per
  layout gave −2.5 %, p = 0.026, inside the floor. Across lists the result
  is not stable: the list built from this cell alone gave −3.9 % (real),
  while the QoS 1 list applied to it gave +3.2 %.
- Held out: io0 QoS 1 at 10 000/s gave −1.2 % (inside the floor; user
  cycles −4.3 %, real). TLS io2 QoS 1 at 10 000/s gave −0.7 % (inside the
  floor), with no regression.
- Contiguity alone: the same 259 symbols, in a random order per seed, give
  −1.3 % on io0 QoS 1 (real, the rule passes). On QoS 0 they give −2.3 %,
  inside the floor.
- Truncation (the N hottest symbols, clustered again) on io0 QoS 1: 32
  symbols give −0.3 % and 96 give −0.1 %. Only the full set gives −2.0 %.
- What remains over `d990dd00` on io0 QoS 1, from per-symbol sampling of
  the two median layouts: branch mispredictions are 286 → 324 per delivery.
  The increase is spread out. The wait and pass functions that the base does
  not have (`wait_bound`, `pass_runnable`, `settled_core`, a
  `run_inner_with` closure) add about 16. `apply_owned_inner`,
  `plan_result_change`, `packet_at` and the closure of `connections_at` add
  3 to 6 each. In `drain_inputs` branch misses hardly move (23 → 24), while
  its cycles rise 2 440 → 3 020 and its size 24.7 → 28.0 KiB.
- On the ordered side, faster passes make smaller batches at a fixed rate.
  With the same code, QoS 1 shows +2.3 % instructions and +1.8 % kernel
  cycles per delivery. Part of the user-side gain is spent there.

## What adoption would involve (not done)

- Linker: the `dist` profile is `lto = "fat"` and `codegen-units = 1`. There
  is no `.cargo/config.toml` and no linker setting, so rustc links through
  `cc`, that is GNU `ld`. Every layout measured here (shuffled or ordered)
  was linked by the toolchain's `rust-lld` (LLD 22). Adoption means linking
  `dist` with `-C link-arg=-fuse-ld=lld` and `-C link-arg=-B<sysroot>/lib/rustlib/<host>/bin/gcc-ld`.
- Names: symbols use the v0 mangling. They carry the crate disambiguator
  (stable while Cargo's metadata is unchanged) and the impl disambiguator
  (`Ms<n>_`, `Xs<n>_`), which is the index of the impl block in its module.
  Adding one impl block renames every later impl's methods. Over 17 commits,
  5 of 138 names were lost. Between `d990dd00` and `f68d8022`, 53 of 259
  were lost. lld ignores missing names with a warning (`--warn-symbol-ordering`
  is on by default). A committed list should therefore hold demangled
  patterns without disambiguators, resolved against the LTO object at link
  time by a linker wrapper. That wrapper is the cost.
- Rot check: fail when a pattern matches no symbol, or more symbols than
  expected. Fail when the link prints an ordering warning. After the link,
  check that the listed symbols are contiguous at the start of `.text` and
  that the block's size is within bounds. `link.py` already does these
  checks.
- `--icf=safe` folds nothing here: the fat-LTO object rustc emits has no
  `.llvm_addrsig` section, so lld treats every section as address-significant.
  The binary is the same size, so behaviour and debugging are unchanged.
  `--icf=all` folds 369 sections (−50 KiB of `.text`). Folded functions
  share one address, so profiles and backtraces name only one of them.
