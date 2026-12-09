#!/usr/bin/env python3
"""profile.py OUTDIR GLOB CELL [CELL ...]: for each cell (IO:PAIRS:QOS:RATE[:tls]), run every layout of GLOB once
without counters (CPU per delivery), pick the median layout by total_us, then `perf record` the coordinator
(main thread) of that layout over the driver's window with three sampling events (user mode):
cpu_cycles, l1i_cache_refill, stall_frontend. Writes OUTDIR/<cell>.data, OUTDIR/runs.jsonl, OUTDIR/median.json.
Measures: run it alone on the host, like `layout_ab.py run`."""
import glob, json, platform, signal, statistics, subprocess, sys, tempfile
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from run_arm64_bench import ensure_driver, make_pki, run_one  # noqa: E402
import layout_ab as L  # noqa: E402

PMU = "armv8_cortex_a76"
EVENTS = [("cyc_u", "cpu_cycles", 20000), ("l1i_u", "l1i_cache_refill", 2000), ("stfe_u", "stall_frontend", 20000)]
ARGS = []
for _, ev, period in EVENTS:
    ARGS += ["-e", f"{PMU}/{ev},period={period}/u"]


class RecordProbe:
    def __init__(self, out): self.out, self.proc, self.pid = out, None, None
    def ready(self, pid): self.pid = pid
    def window_start(self):
        self.proc = subprocess.Popen(["taskset", "-c", "2", "perf", "record", "-q", "--no-buildid-cache",
                                      "-t", str(self.pid), *ARGS, "-o", str(self.out)],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    def window_end(self):
        if self.proc:
            self.proc.send_signal(signal.SIGINT); self.proc.wait(timeout=30)
    def finish(self): return {"data": str(self.out), "coord_tid": self.pid}
    def close(self):
        if self.proc and self.proc.poll() is None:
            self.proc.kill(); self.proc.wait()


def main():
    out = Path(sys.argv[1]); out.mkdir(parents=True, exist_ok=True)
    layouts = sorted(Path(p) for p in glob.glob(sys.argv[2]))
    driver = ensure_driver(out / "gen")
    prefix = ["setarch", platform.machine(), "-R"]
    medians = {}
    with tempfile.TemporaryDirectory(dir="/dev/shm", prefix="order-pki-") as td:
        pki = None
        for cell in sys.argv[3:]:
            parts = cell.split(":")
            io, pairs, qos, rate = map(int, parts[:4]); tls = len(parts) > 4 and parts[4] == "tls"
            if tls and pki is None:
                pki = make_pki(Path(td), 64)
            cpus = "0" if io == 0 else "0,1,2"
            mode = ["--storage-mode", "volatile", "--no-db", "--io-threads", str(io)]
            name = cell.replace(":", "-")
            scores = []
            for b in layouts:
                row = run_one(driver, "mqttiumd", b, mode, pki if tls else None, tls, pairs, qos, rate, 4000, 256,
                              cpus, "3", work_dir="/dev/shm", send_window=8, broker_prefix=prefix,
                              probe=L.BrokerProbe(None, "3", Path("/dev/shm")))
                row.update({"cell": cell, "executable": str(b), "phase": "select"})
                with (out / "runs.jsonl").open("a") as s:
                    s.write(json.dumps(row) + "\n")
                m = L.run_metrics(row)
                if L.usable(row):
                    scores.append((m["total_us"], str(b)))
                print(cell, b.name, L.usable(row), m.get("total_us"), flush=True)
            scores.sort()
            med = scores[(len(scores) - 1) // 2]
            medians[cell] = {"binary": med[1], "total_us": med[0], "all": scores}
            probe = RecordProbe(out / f"{name}.data")
            row = run_one(driver, "mqttiumd", med[1], mode, pki if tls else None, tls, pairs, qos, rate, 4000, 256,
                          cpus, "3", work_dir="/dev/shm", send_window=8, broker_prefix=prefix, probe=probe)
            row.update({"cell": cell, "executable": med[1], "phase": "record",
                        "periods": {e[0]: e[2] for e in EVENTS}})
            with (out / "runs.jsonl").open("a") as s:
                s.write(json.dumps(row) + "\n")
            print(cell, "recorded", med[1], row["valid"], row.get("window_deliveries"), flush=True)
    (out / "median.json").write_text(json.dumps(medians, indent=1))


if __name__ == "__main__":
    main()
