#!/usr/bin/env python3
"""order.py --out ORDER [--max N] [--min-share S] DATA[=WEIGHT] ...

Builds a linker symbol-ordering list (mangled names, one per line) from `perf record` files of the broker's
coordinator thread (profile.py: user-mode samples of cpu_cycles, l1i_cache_refill, stall_frontend).

1. Per data file (one cell), every symbol of the broker binary gets its share of the cell's cycle samples and
   its share of the cell's L1I-refill samples (samples in other objects, libc and the kernel, are left out:
   they are not placed by this link).
2. Heat = weighted mean over cells of max(cycle share, L1I-refill share): a function touched once per pass and
   refetched cold carries refills out of proportion with its cycles, and both kinds belong in the hot set.
3. Hot set = symbols with heat >= --min-share (default 0.0002 = 0.02 %), at most --max.
4. Order: callers grouped with their callees along the per-pass path by C3 call-chain clustering (see main);
   static call edges (`bl`/`b` to a symbol) come from `llvm-objdump -d` of the profiled binary.

Writes ORDER (mangled names) and ORDER.txt (rank, heat, per-cell shares, size, cumulative size, demangled name).
Symbol names are those of the profiled binary; every relink of the same fat-LTO object has the same names."""
import argparse, collections, re, subprocess, sys
from pathlib import Path



def toolchain_bin() -> Path:
    """The active Rust toolchain's LLVM tools (llvm-nm, llvm-objdump: the `llvm-tools` component)."""
    sysroot = subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip()
    host = subprocess.check_output(["rustc", "--print", "host-tuple"], text=True).strip()
    return Path(sysroot) / "lib" / "rustlib" / host / "bin"


TOOLBIN = toolchain_bin()


def binary_path(data: str) -> str:
    """The broker binary of a recording (from its build-id table)."""
    text = subprocess.run(["perf", "buildid-list", "-i", data], capture_output=True, text=True).stdout
    for line in text.splitlines():
        p = line.split(None, 1)
        if len(p) == 2 and not p[1].startswith("[") and ".so" not in p[1] and not p[1].endswith(".ko.xz"):
            return p[1].strip()
    raise SystemExit(f"{data}: no broker binary in the build-id table")


def samples(data: str, binary: str):
    """{event: {symbol: samples}} for the samples in the broker binary."""
    text = subprocess.run(["perf", "report", "-i", data, "--stdio", "--no-children", "-n", "--no-demangle",
                           "--sort", "dso,sym", "--percent-limit", "0", "-F", "sample,dso,sym"],
                          capture_output=True, text=True, check=True).stdout
    out, ev, dso = {}, None, Path(binary).name
    for line in text.splitlines():
        m = re.match(r"# Samples: .* of event '(.*)'", line)
        if m:
            ev = re.search(r"/(\w+),", m.group(1)).group(1); out[ev] = collections.Counter(); continue
        m = re.match(r"\s+(\d+)\s+(\S+)\s+\[[.k]\]\s+(\S+)", line)
        if m and ev and m.group(2) == dso:
            out[ev][m.group(3)] += int(m.group(1))
    return out


def symbols(binary: str):
    """{mangled: size} of the functions of the binary."""
    out = {}
    text = subprocess.run([str(TOOLBIN / "llvm-nm"), "-S", "--defined-only", binary],
                          capture_output=True, text=True, check=True).stdout
    for line in text.splitlines():
        p = line.split()
        if len(p) == 4 and p[2] in "tTwW":
            out[p[3]] = max(out.get(p[3], 0), int(p[1], 16))
    return out


def call_edges(binary: str, hot: set):
    """{caller: set(callee)} for hot callers, from direct branches in the disassembly."""
    edges = collections.defaultdict(set)
    proc = subprocess.Popen([str(TOOLBIN / "llvm-objdump"), "-d", "--no-show-raw-insn", binary],
                            stdout=subprocess.PIPE, text=True)
    cur = None
    head = re.compile(r"^[0-9a-f]+ <(.*)>:$")
    branch = re.compile(r"\s(bl|b)\s+0x[0-9a-f]+ <([^>+]+)(\+0x[0-9a-f]+)?>")
    for line in proc.stdout:
        m = head.match(line)
        if m:
            cur = m.group(1) if m.group(1) in hot else None
            continue
        if cur is None:
            continue
        m = branch.search(line)
        if m and m.group(2) != cur and m.group(2) in hot:
            edges[cur].add(m.group(2))
    proc.wait()
    return edges


def demangle(names):
    text = subprocess.run(["c++filt"], input="\n".join(names), capture_output=True, text=True).stdout
    return text.splitlines()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--max", type=int, default=1000)
    ap.add_argument("--min-share", type=float, default=0.0002)
    ap.add_argument("--page", type=int, default=16384, help="C3 cluster size limit (the kernel page here)")
    ap.add_argument("data", nargs="+")
    a = ap.parse_args()
    cells, binary = [], None
    for spec in a.data:
        path, _, w = spec.partition("=")
        b = binary_path(path)
        cells.append((Path(path).stem, float(w or 1.0), samples(path, b)))
        binary = binary or b
    sizes = symbols(binary)
    heat, shares = collections.Counter(), collections.defaultdict(dict)
    wsum = sum(w for _, w, _ in cells)
    for name, w, s in cells:
        cyc, l1i = s.get("cpu_cycles", {}), s.get("l1i_cache_refill", {})
        tc, tl = sum(cyc.values()) or 1, sum(l1i.values()) or 1
        for sym in set(cyc) | set(l1i):
            if sym not in sizes:
                continue
            c, i = cyc.get(sym, 0) / tc, l1i.get(sym, 0) / tl
            shares[sym][name] = (c, i)
            heat[sym] += w * max(c, i) / wsum
    hot = [s for s, h in heat.most_common() if h >= a.min_share][: a.max]
    hotset = set(hot)
    edges = call_edges(binary, hotset)
    # C3 call-chain clustering (Ottoni and Maher, CGO 2017; lld's hfsort): hottest function first, its cluster
    # is appended to the cluster of its hottest caller unless the merged cluster would exceed one page; the
    # clusters are then sorted by density (heat per byte). Edge weights are not measured (no call-graph
    # sampling on this build): the hottest static caller stands for the most frequent one.
    callers = collections.defaultdict(set)
    for c, callees in edges.items():
        for f in callees:
            callers[f].add(c)
    cluster = {s: [s] for s in hot}
    owner = {s: s for s in hot}
    size = {s: max(sizes[s], 1) for s in hot}
    for f in hot:
        cand = [c for c in callers.get(f, ()) if c != f]
        if not cand:
            continue
        p = max(cand, key=lambda c: heat[c])
        cp, cf = owner[p], owner[f]
        if cp == cf or size[cp] + size[cf] > a.page:
            continue
        for s in cluster[cf]:
            owner[s] = cp
        cluster[cp] += cluster.pop(cf)
        size[cp] += size.pop(cf)
    roots = sorted(cluster, key=lambda r: -sum(heat[s] for s in cluster[r]) / size[r])
    placed = [s for r in roots for s in cluster[r]]
    Path(a.out).write_text("".join(s + "\n" for s in placed))
    names = demangle(placed)
    cum = 0
    with open(a.out + ".txt", "w") as f:
        f.write(f"# binary {binary}\n# cells " + " ".join(f"{n}={w}" for n, w, _ in cells)
                + f"\n# {len(placed)} symbols, min share {a.min_share}\n"
                + "# rank heat% size cum_KiB  per cell (cycles% / l1i%)  name\n")
        for r, (s, d) in enumerate(zip(placed, names), 1):
            cum += sizes[s]
            per = " ".join(f"{shares[s].get(n, (0, 0))[0]*100:5.2f}/{shares[s].get(n, (0, 0))[1]*100:5.2f}"
                           for n, _, _ in cells)
            f.write(f"{r:4d} {heat[s]*100:6.3f} {sizes[s]:6d} {cum/1024:7.1f}  {per}  {d}\n")
    print(f"{len(placed)} symbols, {cum/1024:.1f} KiB in {len(roots)} clusters; heat kept"
          f" {sum(heat[s] for s in placed)/sum(heat.values())*100:.1f}%; static edges {sum(len(v) for v in edges.values())}")


if __name__ == "__main__":
    main()
