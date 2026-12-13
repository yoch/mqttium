#!/usr/bin/env python3
"""Adversarial & balanced ARM64 load matrix runner (schema v2):
   fan-out (1:N), fan-in (N:1), slow-subscriber isolation, session churn under QoS 1,
   idle keep-alive connections, and mixed 256B + 64KiB workloads across mqttiumd and Mosquitto.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time

from run_arm64_bench import (
    DEFAULT_V2_WINDOW,
    MOSQUITTO_QUEUE_LINES,
    HostWatch,
    _fmt_ms,
    apply_runner_validity,
    build_driver,
    check_cpu_sets,
    driver_identity,
    mosquitto_identity,
    mosquitto_persistence_lines,
    run_driver_with_sync,
    runner_guard_args,
    window_reasons,
)

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def ensure_driver(build_dir: Path | None = None) -> Path:
    """Always built from the current source into `build_dir` (a fresh directory when None)."""
    return build_driver(HERE / "arm64_matrix_bench.c", build_dir, "arm64_matrix_bench", [])


def wait_port(port: int, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.02)
    raise RuntimeError(f"broker did not listen on 127.0.0.1:{port}")


def _int_flag(args: list[str], flag: str, default: int) -> int:
    if flag in args:
        idx = args.index(flag)
        if idx + 1 < len(args):
            return int(args[idx + 1])
    return default


def resolve_matrix_profile_params(
    *,
    compat_0050: bool = False,
    send_window: int | None = None,
    large_window: int | None = None,
    mosquitto_max_inflight: int | None = None,
    warmup_ms: int | None = None,
    send_connect_rm: bool | None = None,
) -> dict:
    """Resolve explicit matrix parameters for either v2 or --compat-0050."""
    if compat_0050:
        eff_win = 8 if send_window is None else send_window
        eff_lwin = 4 if large_window is None else large_window
        eff_mosq = 64 if mosquitto_max_inflight is None else mosquitto_max_inflight
        eff_wu = 0 if warmup_ms is None else warmup_ms
        eff_rm = False if send_connect_rm is None else send_connect_rm
        mode = "compat-0050"
    else:
        eff_win = DEFAULT_V2_WINDOW if send_window is None else send_window
        eff_lwin = min(eff_win, 16) if large_window is None else large_window
        eff_mosq = eff_win if mosquitto_max_inflight is None else mosquitto_max_inflight
        eff_wu = 500 if warmup_ms is None else warmup_ms
        eff_rm = True if send_connect_rm is None else send_connect_rm
        mode = "v2"
    return {
        "profile_mode": mode,
        "send_window": eff_win,
        "large_window": eff_lwin,
        "mosquitto_max_inflight": eff_mosq,
        "warmup_ms": eff_wu,
        "send_connect_rm": eff_rm,
    }


def run_case(
    driver: Path,
    label: str,
    kind: str,
    binary: Path,
    extra: list[str],
    case_name: str,
    case_args: list[str],
    work_dir: str,
    broker_cpus: str,
    gen_cpus: str,
    *,
    compat_0050: bool = False,
    send_window: int | None = None,
    large_window: int | None = None,
    mosquitto_max_inflight: int | None = None,
    warmup_ms: int | None = None,
    send_connect_rm: bool | None = None,
    idle_conns: int = 0,
    keepalive_s: int = 30,
    gen_threads: int = 1,
    allow_cpu_overlap: bool = False,
    max_host_busy: float = 0.5,
    max_foreign_busy: float = 0.3,
    settle_s: float = 20.0,
    mosquitto_fragment: str | None = None,
    mosquitto_queue: str = "unbounded",
) -> dict:
    runner_reasons = check_cpu_sets(broker_cpus, gen_cpus, allow_overlap=allow_cpu_overlap)
    driver_ident = driver_identity(driver, expect_source=HERE / "arm64_matrix_bench.c")
    resolved = resolve_matrix_profile_params(
        compat_0050=compat_0050,
        send_window=send_window,
        large_window=large_window,
        mosquitto_max_inflight=mosquitto_max_inflight,
        warmup_ms=warmup_ms,
        send_connect_rm=send_connect_rm,
    )
    port = free_port()
    eff_args = list(case_args)
    if "--window" not in eff_args:
        eff_args += ["--window", str(resolved["send_window"])]
    if "--large-window" not in eff_args:
        eff_args += ["--large-window", str(resolved["large_window"])]
    if "--warmup-ms" not in eff_args:
        eff_args += ["--warmup-ms", str(resolved["warmup_ms"])]
    if not resolved["send_connect_rm"] and "--no-connect-rm" not in eff_args:
        eff_args.append("--no-connect-rm")
    if idle_conns > 0 and "--idle-conns" not in eff_args:
        eff_args += ["--idle-conns", str(idle_conns), "--keepalive", str(keepalive_s)]
    if gen_threads > 1 and "--threads" not in eff_args:
        eff_args += ["--threads", str(gen_threads)]

    eff_warmup = _int_flag(eff_args, "--warmup-ms", resolved["warmup_ms"])
    eff_dur = _int_flag(eff_args, "--duration-ms", 2000)
    eff_idle = _int_flag(eff_args, "--idle-conns", idle_conns)
    groups = _int_flag(eff_args, "--groups", 1)
    pubs = _int_flag(eff_args, "--pubs-per-group", 1)
    subs = _int_flag(eff_args, "--subs-per-group", 1)
    large_pairs = _int_flag(eff_args, "--large-pairs", 0)
    churners = _int_flag(eff_args, "--churners", 0)
    needed_conns = max(1024, groups * (pubs + subs) + 2 * large_pairs + churners + eff_idle + 128)

    watch = HostWatch(broker_cpus, gen_cpus, max_busy=max_host_busy,
                      max_foreign=max_foreign_busy, settle_s=settle_s)
    watch.before()
    with tempfile.TemporaryDirectory(dir=work_dir, prefix=f"matrix-{label}-") as td:
        td_path = Path(td)
        if kind == "mqttiumd":
            cmd = [
                *(["taskset", "-c", broker_cpus] if broker_cpus else []), str(binary),
                "--listen", f"127.0.0.1:{port}",
                "--events", str(td_path / "events.jsonl"),
                "--event-level", "ops",
            ]
            if "--max-connections" not in extra:
                cmd += ["--max-connections", str(needed_conns)]
            extra = [a.replace("{run_dir}", str(td_path)) for a in extra]
            if "--no-db" not in extra:
                cmd += ["--db", str(td_path / "store.sqlite")]
            cmd += [a for a in extra if a != "--no-db"]
            config_text = None
        else:
            conf = td_path / "mosquitto.conf"
            config_text = "\n".join([
                f"listener {port} 127.0.0.1",
                # Both brokers then send acknowledgements at once (mqttiumd sets TCP_NODELAY).
                "set_tcp_nodelay true",
                "max_connections -1",
                f"max_inflight_messages {resolved['mosquitto_max_inflight']}",
                *MOSQUITTO_QUEUE_LINES[mosquitto_queue],
                "allow_anonymous true",
                *mosquitto_persistence_lines(mosquitto_fragment, td_path),
                "log_type error",
                "",
            ])
            conf.write_text(config_text)
            cmd = [*(["taskset", "-c", broker_cpus] if broker_cpus else []), str(binary), "-c", str(conf)]

        proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )
        try:
            wait_port(port)
            gen_cmd = [
                *(["taskset", "-c", gen_cpus] if gen_cpus else []), str(driver),
                "--host", "127.0.0.1", "--port", str(port),
                *eff_args,
            ]
            timeout_s = max(45.0, (eff_warmup + eff_dur) / 1000.0 + 35.0)
            threads: dict = {}
            (
                rc,
                stdout,
                stderr,
                broker_cpu_win,
                broker_cpu_drain,
                gen_proc_cpu,
                synced,
                clock_source,
            ) = run_driver_with_sync(gen_cmd, proc.pid, timeout_s=timeout_s, watch=watch, threads=threads)
            if rc != 0:
                raise RuntimeError(f"matrix driver failed ({rc}): {stderr}")
            data = json.loads(stdout.strip().splitlines()[-1])
            runner_reasons += watch.reasons()
            runner_reasons += window_reasons(
                data,
                requested=_int_flag(eff_args, "--window", resolved["send_window"]),
                qos=_int_flag(eff_args, "--qos", 1),
                compat_0050=compat_0050,
                requested_large=_int_flag(eff_args, "--large-window", resolved["large_window"]),
            )
            apply_runner_validity(data, runner_reasons, {
                **watch.checks(),
                "cpu_overlap_override": "cpu_overlap" in runner_reasons,
                "load_average_1m": float(Path("/proc/loadavg").read_text().split()[0]),
            })
            data["driver"] = driver_ident
            data["broker_cpu_window_s"] = broker_cpu_win
            data["broker_cpu_with_drain_s"] = broker_cpu_drain
            data["broker_cpu_synced"] = synced
            data["broker_cpu_clock_source"] = clock_source
            data["generator_cpu_process_s"] = gen_proc_cpu
            # Per broker thread over [MEAS_START, MEAS_END]; absent when unsynced.
            data["broker_threads_window"] = threads.get("window")
            data["run_params"] = {
                **resolved,
                "case": case_name,
                "case_args": eff_args,
                "idle_conns": eff_idle,
                "keepalive_s": keepalive_s,
                "broker_cpus": broker_cpus,
                "gen_cpus": gen_cpus,
                "gen_threads": gen_threads,
            }
            data["label"] = label
            data["case"] = case_name
            data["cmd"] = cmd
            if config_text is not None:
                data["config_text"] = config_text
                data["mosquitto_queue"] = mosquitto_queue
                data["mosquitto_conf_fragment"] = mosquitto_fragment
            return data
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


SCENARIOS: list[tuple[str, list[str]]] = [
    ("fanout-1x4-q1",   ["--groups", "4", "--pubs-per-group", "1", "--subs-per-group", "4",  "--qos", "1", "--rate", "40000", "--duration-ms", "2000"]),
    ("fanout-1x16-q1",  ["--groups", "2", "--pubs-per-group", "1", "--subs-per-group", "16", "--qos", "1", "--rate", "15000", "--duration-ms", "2000"]),
    ("fanout-1x16-q0",  ["--groups", "2", "--pubs-per-group", "1", "--subs-per-group", "16", "--qos", "0", "--rate", "30000", "--duration-ms", "2000"]),
    ("fanin-32x1-q1",   ["--groups", "1", "--pubs-per-group", "32", "--subs-per-group", "1", "--qos", "1", "--rate", "80000", "--duration-ms", "2000"]),
    ("slow-sub-q0",     ["--groups", "2", "--pubs-per-group", "1", "--subs-per-group", "4", "--slow-subs", "1", "--qos", "0", "--rate", "40000", "--duration-ms", "2000"]),
    ("slow-sub-q1",     ["--groups", "2", "--pubs-per-group", "1", "--subs-per-group", "4", "--slow-subs", "1", "--qos", "1", "--rate", "20000", "--duration-ms", "2000"]),
    ("churn-q1",        ["--groups", "8", "--pubs-per-group", "1", "--subs-per-group", "1", "--churners", "4", "--qos", "1", "--rate", "30000", "--duration-ms", "2000"]),
    ("mixed-256b-64k",  ["--groups", "16", "--pubs-per-group", "1", "--subs-per-group", "1", "--large-pairs", "2", "--qos", "1", "--rate", "30000", "--large-rate", "400", "--duration-ms", "2000"]),
]


def format_matrix_line(label: str, r: dict) -> str:
    d = r["deliv_fast_ms"]
    p999 = d[3] if len(d) > 3 else d[2]
    ds = r.get("deliv_fast_submit_ms", d)
    lag = r.get("schedule_lag_ms", [0.0, 0.0, 0.0, 0.0])
    gen_u = r.get("generator_cpu_util", 0.0)
    shortfall = r.get("shortfall_fast_pct", r.get("loss_fast_pct", 0.0))
    sub_loss = r.get("submit_loss_fast_pct", r.get("loss_fast_pct", 0.0))
    eff_w = f"{r.get('effective_window_min', r.get('window', '?'))}"
    if "valid" not in r:
        status = "UNVERSIONED"
    elif r["valid"]:
        status = "ok"
    else:
        status = f"INVALID({','.join(r.get('invalid_reasons', []))})"
    return (
        f"{label:16s} pub={r['pub_mps']:8.0f}/s deliv={r['deliv_fast_mps']:8.0f}/s "
        f"sub={r['submitted_fast']:6d}/{r.get('scheduled_fast', r['submitted_fast']):6d} "
        f"late={r.get('submitted_late_fast', 0):5d} wdrop={r.get('dropped_by_window_fast', 0):5d} eff_w={eff_w} "
        f"shortfall={shortfall:5.2f}% sub_loss={sub_loss:5.2f}% dup={r.get('duplicates_fast', 0)} "
        f"disc={r['disconnects_fast']} churn={r['churn_completed']:3d} "
        f"co_p50/p99/p99.9={_fmt_ms(d[0])}/{_fmt_ms(d[2])}/{_fmt_ms(p999)}ms "
        f"sub_p99={_fmt_ms(ds[2])}ms lag_p99={_fmt_ms(lag[2])}ms gen_u={gen_u:.2f} {status}"
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", default=str(REPO / "target/dist/mqttiumd"))
    ap.add_argument("--mosquitto", default="/usr/sbin/mosquitto")
    ap.add_argument("--work-dir", default="/tmp")
    ap.add_argument("--broker-cpus", default="0,1,2")
    ap.add_argument("--gen-cpus", default="3")
    ap.add_argument("--only", choices=["all", "volatile", "log", "mosquitto"], default="all")
    ap.add_argument("--delivery-shards", type=int, default=0)
    ap.add_argument("--io-threads", type=int, default=2)
    ap.add_argument("--compat-0050", action="store_true", help="Reproduce report 0050 defaults (window 8, large 4, Mosquitto inflight 64, no CONNECT RM, no warm-up)")
    ap.add_argument("--window", type=int, default=None)
    ap.add_argument("--large-window", type=int, default=None)
    ap.add_argument("--mosquitto-max-inflight", type=int, default=None)
    ap.add_argument("--warmup-ms", type=int, default=None)
    ap.add_argument("--no-connect-rm", action="store_true")
    ap.add_argument("--idle-conns", type=int, default=0)
    ap.add_argument("--keepalive", type=int, default=30)
    ap.add_argument("--strict", action="store_true", help="Exit non-zero if any run is invalid")
    ap.add_argument("--build-dir", default=None, help="Directory to build the generator into (default: a fresh one)")
    ap.add_argument("--gen-threads", type=int, default=1)
    runner_guard_args(ap)
    ap.add_argument("--cases", default="")
    ap.add_argument("--out", default="")
    args = ap.parse_args()

    driver = ensure_driver(Path(args.build_dir) if args.build_dir else None)
    bin_path = Path(args.binary)
    mosq_path = Path(args.mosquitto)
    shard_args = ["--delivery-shards", str(args.delivery_shards)] if args.delivery_shards > 0 else []
    suffix = f"-s{args.delivery_shards}" if args.delivery_shards > 0 else ""
    targets = []
    if args.only in ("all", "volatile"):
        targets.append((f"mqttiumd-vol{suffix}", "mqttiumd", bin_path, ["--storage-mode", "volatile", "--no-db", "--io-threads", str(args.io_threads), *shard_args]))
    if args.only in ("all", "log"):
        targets.append((f"mqttiumd-log{suffix}", "mqttiumd", bin_path, ["--storage-mode", "log", "--io-threads", str(args.io_threads), *shard_args]))
    if args.only in ("all", "mosquitto"):
        reference = mosquitto_identity(mosq_path)
        targets.append((f"mosquitto-{reference['version']}", "mosquitto", mosq_path, []))

    wanted = {c.strip() for c in args.cases.split(",") if c.strip()}
    rows = []
    any_invalid = False
    for case_name, case_args in SCENARIOS:
        if wanted and case_name not in wanted:
            continue
        print(f"\n=== {case_name} ===", flush=True)
        for label, kind, binary, extra in targets:
            r = run_case(
                driver, label, kind, binary, extra, case_name, case_args,
                args.work_dir, args.broker_cpus, args.gen_cpus,
                compat_0050=args.compat_0050,
                send_window=args.window,
                large_window=args.large_window,
                mosquitto_max_inflight=args.mosquitto_max_inflight,
                warmup_ms=args.warmup_ms,
                send_connect_rm=(False if args.no_connect_rm else None),
                idle_conns=args.idle_conns,
                keepalive_s=args.keepalive,
                gen_threads=args.gen_threads,
                allow_cpu_overlap=args.allow_cpu_overlap,
                max_host_busy=args.max_host_busy,
                max_foreign_busy=args.max_foreign_busy,
                settle_s=args.settle_s,
            )
            if kind == "mosquitto":
                r["reference"] = reference
            rows.append(r)
            if r.get("valid") is not True:
                any_invalid = True
            print(format_matrix_line(label, r), flush=True)
    if args.out:
        Path(args.out).write_text(json.dumps(rows, indent=2))
    if args.strict and any_invalid:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
