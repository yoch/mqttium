#!/usr/bin/env python3
"""link.py CAPTURE ORDER NAME SEEDS OUTDIR [--head N] [--icf]

Links the captured fat-LTO link of CAPTURE again with the toolchain's ld.lld, once per seed:
  --shuffle-sections=.text.*=SEED  --symbol-ordering-file=ORDER[first N lines]  [--icf=safe]
lld shuffles the input sections first, then sorts them by the ordering file's priority (stable): the listed
symbols' sections come first, in list order, the rest keep the shuffled order ("cold-shuffled").
Writes OUTDIR/NAME-sSEED, appends to OUTDIR/PROVENANCE, and checks the placement: the listed symbols found in
the binary must occupy the start of .text in list order, identical across seeds; the rest must differ.
A capture is the directory `layout_ab.py layouts` keeps (`NAME.capture`)."""
import argparse, hashlib, json, subprocess, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import layout_ab as L  # noqa: E402
from order import TOOLBIN  # noqa: E402


def text_symbols(binary: Path):
    """[(address, size, name)] of the functions, by address."""
    out = []
    for line in subprocess.run([str(TOOLBIN / "llvm-nm"), "-S", "-n", "--defined-only", str(binary)],
                               capture_output=True, text=True, check=True).stdout.splitlines():
        p = line.split()
        if len(p) == 4 and p[2] in "tTwW":
            out.append((int(p[0], 16), int(p[1], 16), p[3]))
    return out


def text_start(binary: Path) -> int:
    for line in subprocess.run(["readelf", "-SW", str(binary)], capture_output=True, text=True).stdout.splitlines():
        p = line.replace("[ ", "[").split()
        if len(p) > 3 and p[1] == ".text":
            return int(p[3], 16)
    raise SystemExit("no .text")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("capture"); ap.add_argument("order"); ap.add_argument("name"); ap.add_argument("seeds")
    ap.add_argument("outdir"); ap.add_argument("--head", type=int, default=0); ap.add_argument("--icf", action="store_true")
    a = ap.parse_args()
    capture, out = Path(a.capture), Path(a.outdir)
    out.mkdir(parents=True, exist_ok=True)
    names = [l.strip() for l in Path(a.order).read_text().splitlines() if l.strip()]
    if a.head:
        names = names[: a.head]
    order = out / f"{a.name}.order"
    order.write_text("".join(n + "\n" for n in names))
    captured = [str(capture / x) if x.startswith("inputs/") else x for x in (capture / "link.args").read_text().splitlines()]
    source = json.loads((capture / "source.json").read_text())
    gcc_ld = L.lld_dir()
    hot_layouts, records = [], []
    for seed in [int(s) for s in a.seeds.split(",")]:
        binary = out / f"{a.name}-s{seed}"
        extra = [f"-Wl,--symbol-ordering-file={order}"] + (["-Wl,--icf=safe"] if a.icf else [])
        r = subprocess.run(["cc", *L.relink_arguments(captured, binary, seed, gcc_ld), *extra],
                           capture_output=True, text=True)
        if r.returncode:
            raise SystemExit(r.stderr[-3000:])
        warnings = [l for l in r.stderr.splitlines() if "warning" in l]
        syms = text_symbols(binary)
        start = text_start(binary)
        listed = set(names)
        addr = {}
        for ad, sz, n in syms:
            addr.setdefault(n, (ad, sz))
        found = [n for n in names if n in addr]
        hot = sorted((addr[n][0], n) for n in found)
        in_order = [n for _, n in hot] == found
        end = max(addr[n][0] + addr[n][1] for n in found)
        first_cold = min((ad for ad, sz, n in syms if n not in listed and ad >= start), default=None)
        contiguous = first_cold is None or first_cold >= end
        hot_layouts.append(tuple((addr[n][0], n) for n in found))
        rec = {"name": a.name, "commit": source["commit"], "seed": seed, "layout": binary.name,
               "md5": hashlib.md5(binary.read_bytes()).hexdigest(), "order": str(order), "listed": len(names),
               "found": len(found), "text_start": hex(start), "hot_first": hex(hot[0][0]) if hot else None,
               "hot_end": hex(end), "hot_kib": round((end - start) / 1024, 1), "in_list_order": in_order,
               "contiguous_at_start": contiguous and hot[0][0] - start < 64, "icf": a.icf,
               "lld_warnings": len(warnings), "warning_sample": warnings[:3]}
        records.append(rec)
        print(json.dumps(rec), flush=True)
    with (out / "PROVENANCE").open("a") as s:
        for rec in records:
            s.write(json.dumps(rec) + "\n")
    same_hot = len(set(hot_layouts)) == 1
    cold = {r["md5"] for r in records}
    print(f"hot placement identical across seeds: {same_hot}; distinct binaries: {len(cold)}/{len(records)}")
    if not all(r["in_list_order"] and r["contiguous_at_start"] for r in records) or len(cold) != len(records):
        raise SystemExit("placement check failed")


if __name__ == "__main__":
    main()
