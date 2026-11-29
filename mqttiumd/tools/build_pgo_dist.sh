#!/usr/bin/env bash
# Opt-in profile-guided build of the distributed executable.
#
#     tools/build_pgo_dist.sh OUT_DIR [--broker-cpus 0,1,2] [--gen-cpus 3]
#                             [--jobs N] [--target-root DIR] [--rebuild-check]
#                             [--allow-dirty]
#
# Run from anywhere; it works in mqttiumd/. Stage 1 builds an instrumented
# `dist` executable (-Cprofile-generate) in a target directory of its own.
# The training shapes of tools/pgo/manifest.json then run against it with
# the existing load drivers, one LLVM_PROFILE_FILE directory per shape; a
# shape fails the build when a run exits non-zero, when its driver reports
# a disconnect, a refusal, an invalid packet or a lost QoS 1 delivery, or
# when it left no profile data. Each shape is merged with the pinned
# toolchain's llvm-profdata, scaled so that its maximum function count
# equals the largest of all shapes, and merged again with the manifest's
# weight. Stage 2 builds the one PGO `dist` executable (-Cprofile-use) in
# another target directory and copies it to OUT_DIR/mqttiumd.
#
# Beside it the script archives what the binary was made from:
# PROVENANCE.json (git revision and dirtiness, rustc -Vv, cargo -V,
# llvm-profdata --version, the exact RUSTFLAGS and cargo command of both
# stages, per-shape counters and weights, sha256 of the binary, of the
# merged profile and of the manifest), toolchain.txt, manifest.json,
# merged.profdata, profiles/<shape>.profdata, training/ (driver output),
# logs/ and SHA256SUMS. --rebuild-check builds stage 2 a second time in a
# fresh target directory and fails unless the two binaries are identical.
#
# Nothing here changes Cargo.toml, `target/` or the normal build:
# `cargo build -p mqttiumd --profile dist --locked` stays non-PGO. OUT_DIR
# must be new or empty and outside the work tree; the work tree must be
# clean unless --allow-dirty (recorded). The stage target directories go
# under OUT_DIR/build and are removed at the end, unless --target-root names
# a directory to keep them in. The held-out shapes of the manifest are never
# run here: they are the validation set of the resulting binary.
#
# Needs: the pinned toolchain with `rustup component add llvm-tools`, cc
# and OpenSSL headers (the load drivers), taskset, python3 >= 3.11.
set -euo pipefail

die() { echo "build_pgo_dist: $*" >&2; exit 1; }

[ $# -ge 1 ] || die "usage: tools/build_pgo_dist.sh OUT_DIR [--broker-cpus L] [--gen-cpus L] [--jobs N] [--target-root DIR] [--rebuild-check] [--allow-dirty]"
OUT_ARG=$1
shift
BROKER_CPUS=0,1,2
GEN_CPUS=3
JOBS=$(nproc)
TARGET_ROOT=
REBUILD_CHECK=0
ALLOW_DIRTY=0
while [ $# -gt 0 ]; do
    case $1 in
        --broker-cpus) BROKER_CPUS=${2:?}; shift 2 ;;
        --gen-cpus) GEN_CPUS=${2:?}; shift 2 ;;
        --jobs) JOBS=${2:?}; shift 2 ;;
        --target-root) TARGET_ROOT=${2:?}; shift 2 ;;
        --rebuild-check) REBUILD_CHECK=1; shift ;;
        --allow-dirty) ALLOW_DIRTY=1; shift ;;
        *) die "unknown option $1" ;;
    esac
done

MQ=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$MQ"
REPO=$(git rev-parse --show-toplevel)
MANIFEST=$MQ/tools/pgo/manifest.json
[ -f "$MANIFEST" ] || die "missing $MANIFEST"

mkdir -p "$OUT_ARG"
OUT=$(cd "$OUT_ARG" && pwd -P)
[ -z "$(ls -A "$OUT")" ] || die "$OUT is not empty"
case "$OUT/" in "$(cd "$REPO" && pwd -P)/"*) die "$OUT is inside the work tree" ;; esac
if [ -n "$TARGET_ROOT" ]; then
    mkdir -p "$TARGET_ROOT"
    TARGET_ROOT=$(cd "$TARGET_ROOT" && pwd -P)
    KEEP_TARGETS=1
else
    TARGET_ROOT=$OUT/build
    KEEP_TARGETS=0
fi

REVISION=$(git rev-parse HEAD)
DIRTY=$(git status --porcelain --untracked-files=normal)
if [ -n "$DIRTY" ] && [ "$ALLOW_DIRTY" != 1 ]; then
    die "the work tree is not clean (commit, or pass --allow-dirty to record it):
$DIRTY"
fi

for tool in cargo rustc taskset cc gcc python3 sha256sum; do
    command -v "$tool" >/dev/null || die "$tool not found"
done
PYTHON=$(command -v python3)
"$PYTHON" -c 'import sys; sys.exit(sys.version_info < (3, 11))' || die "python3 >= 3.11 required"
# rustc and cargo resolve through rust-toolchain.toml here.
HOST=$(rustc -vV | sed -n 's/^host: //p')
SYSROOT=$(rustc --print sysroot)
LLVM_PROFDATA=$SYSROOT/lib/rustlib/$HOST/bin/llvm-profdata
[ -x "$LLVM_PROFDATA" ] || die "no $LLVM_PROFDATA: run rustup component add llvm-tools --toolchain $(rustc -V | cut -d' ' -f2)"

mkdir -p "$OUT/logs" "$OUT/training" "$OUT/profiles" "$OUT/work"
WORK=$OUT/work
{
    rustc -Vv
    echo
    cargo -V
    echo
    "$LLVM_PROFDATA" --version
} > "$OUT/toolchain.txt"
cp "$MANIFEST" "$OUT/manifest.json"
STARTED=$(date -u +%Y-%m-%dT%H:%M:%SZ)
echo "build_pgo_dist: revision $REVISION${DIRTY:+ (dirty)}, out $OUT"

# The manifest is validated before anything is built.
"$PYTHON" - "$OUT/manifest.json" <<'PY'
import json, re, sys
m = json.load(open(sys.argv[1]))
known = {"python", "bin", "bin_pinned", "work", "out", "broker_cpus", "gen_cpus"}
held_known = known | {"targets", "passes", "baseline", "candidate"}
checks = {"campaign", "qos0", "qos1", "profile"}
assert m.get("schema") == "mqttiumd-pgo-manifest/1", "unknown manifest schema"
ids = [s["id"] for s in m["training"] + m["held_out"]]
assert len(ids) == len(set(ids)), "duplicate shape ids"
assert all(re.fullmatch(r"[A-Za-z0-9._-]+", i) for i in ids), "bad shape id"
weights = [s["weight"] for s in m["training"]]
assert all(isinstance(w, int) and w > 0 for w in weights), "weights must be positive integers"
assert sum(weights) == 100, f"weights sum to {sum(weights)}, not 100"
def holes(argv):
    return {h for a in argv for h in re.findall(r"\{([a-z_]+)\}", a)}
train = []
for s in m["training"]:
    assert s["runs"], f"{s['id']} has no run"
    for r in s["runs"]:
        assert r["check"] in checks, f"{s['id']}: unknown check {r['check']}"
        assert r.get("taskset", "gen") == "gen", f"{s['id']}: unknown taskset"
        assert holes(r["argv"]) <= known, f"{s['id']}: unknown placeholder {holes(r['argv']) - known}"
        train.append(tuple(r["argv"]))
for s in m["held_out"]:
    assert s.get("untrained"), f"{s['id']} does not say what is untrained"
    for r in s["runs"]:
        assert holes(r["argv"]) <= held_known, f"{s['id']}: unknown placeholder"
        assert tuple(r["argv"]) not in train, f"{s['id']} repeats a training argv"
print(f"manifest: {len(m['training'])} training shapes, {len(m['held_out'])} held out, weights sum 100")
PY

# Exactly these flags, and nothing inherited, reach rustc.
clean_env=(env -u CARGO_TARGET_DIR -u CARGO_BUILD_TARGET_DIR -u CARGO_ENCODED_RUSTFLAGS
           -u CARGO_BUILD_RUSTFLAGS -u RUSTFLAGS -u RUSTC_WRAPPER -u CARGO_BUILD_RUSTC_WRAPPER
           -u CARGO_PROFILE_DIST_LTO -u CARGO_PROFILE_DIST_CODEGEN_UNITS -u CARGO_PROFILE_RELEASE_DEBUG)
CARGO_ARGS=(build -j "$JOBS" --locked --profile dist -p mqttiumd --bin mqttiumd)

# Stage 1. Build scripts are compiled with the same RUSTFLAGS and write
# profiles when they run; LLVM_PROFILE_FILE sends those to a directory that
# is discarded, never merged.
# The default profile directory is fixed per target root so that a kept
# stage 1 target stays valid across runs; it must stay empty in training.
GEN_DEFAULT=$TARGET_ROOT/profraw-default
rm -rf "$GEN_DEFAULT"
mkdir -p "$GEN_DEFAULT" "$WORK/profraw-build"
RUSTFLAGS_GEN="-Cprofile-generate=$GEN_DEFAULT"
echo "build_pgo_dist: stage 1 (instrumented), RUSTFLAGS=$RUSTFLAGS_GEN"
SECONDS=0
"${clean_env[@]}" RUSTFLAGS="$RUSTFLAGS_GEN" LLVM_PROFILE_FILE="$WORK/profraw-build/%p.profraw" \
    cargo "${CARGO_ARGS[@]}" --target-dir "$TARGET_ROOT/stage1" > "$OUT/logs/stage1.log" 2>&1 \
    || { tail -30 "$OUT/logs/stage1.log" >&2; die "stage 1 build failed"; }
STAGE1_SECONDS=$SECONDS
INSTRUMENTED=$WORK/mqttiumd-instrumented
cp "$TARGET_ROOT/stage1/dist/mqttiumd" "$INSTRUMENTED"
# A wrapper for the drivers that start the broker themselves.
printf '#!/usr/bin/env bash\nexec taskset -c %s %s "$@"\n' "$BROKER_CPUS" "$INSTRUMENTED" > "$WORK/mqttiumd-pinned"
chmod +x "$WORK/mqttiumd-pinned"

# Training, checks, per-shape merge, weighted merge.
echo "build_pgo_dist: training"
SECONDS=0
"$PYTHON" - "$OUT" "$MQ" "$PYTHON" "$INSTRUMENTED" "$BROKER_CPUS" "$GEN_CPUS" "$LLVM_PROFDATA" "$GEN_DEFAULT" <<'PY'
import hashlib, json, os, re, subprocess, sys, tempfile, time
from pathlib import Path

out, mq, python, binary, broker_cpus, gen_cpus, profdata, default_dir = sys.argv[1:]
out, mq = Path(out), Path(mq)
work = out / "work"
manifest = json.loads((out / "manifest.json").read_text())
default_dir = Path(default_dir)


def fail(message):
    raise SystemExit(f"build_pgo_dist: {message}")


def campaign_rows(path):
    if not path.exists():
        fail(f"{path} was not written")
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    if not rows:
        fail(f"{path} is empty")
    problems = []
    for row in rows:
        name = row.get("case_name")
        if "deliv_fast_mps" in row:  # matrix driver
            bad = {k: row[k] for k in ("disconnects_fast", "acked_refused_fast", "acked_refused_large",
                                       "invalid") if row[k]}
            if row["delivered_fast"] == 0:
                bad["delivered_fast"] = 0
        else:  # pairs driver
            bad = {k: row[k] for k in ("disconnects", "acked_refused", "invalid", "ack_missing") if row[k]}
            if row["delivered_after_drain"] == 0:
                bad["delivered_after_drain"] = 0
            if row["qos"] == 1 and row["delivered_after_drain"] < row["submitted"]:
                bad["lost"] = row["submitted"] - row["delivered_after_drain"]
        if bad:
            problems.append(f"{name}: {bad}")
    return rows, problems


def last_json(text):
    lines = [line for line in text.splitlines() if line.startswith("{")]
    if not lines:
        fail("the driver printed no JSON")
    return json.loads(lines[-1])


def check(kind, argv, stdout, shape_out):
    if kind == "campaign":
        rows, problems = campaign_rows(Path(argv[argv.index("--out") + 1]))
        return {"rows": len(rows)}, problems
    if kind == "qos0":
        r = last_json(stdout)
        problems = [f"closed_subscribers={r['closed_subscribers']}"] if r["closed_subscribers"] else []
        if r["received_min"] == 0:
            problems.append("a subscriber received nothing")
        return r, problems
    if kind == "qos1":
        r = last_json(stdout)
        expected = r["pairs"] * r["messages"]
        return r, ([] if r["received"] == expected else [f"received {r['received']} of {expected}"])
    if kind == "profile":
        directory = Path(argv[argv.index("--out") + 1])
        if (directory / "failure.json").exists():
            return {}, [(directory / "failure.json").read_text().strip()]
        r = json.loads((directory / "result.json").read_text())
        profile, problems = argv[2], []
        if profile == "close" and r["trials"] != int(argv[argv.index("--rounds") + 1]):
            problems.append(f"trials {r['trials']}")
        if profile == "waiting":
            depth, rounds = (int(argv[argv.index(k) + 1]) for k in ("--depth", "--rounds"))
            w = r["wire_totals"]
            if r["ordered_unique"] != depth * rounds or w["observed_pubcomp"] != depth * rounds:
                problems.append(f"wire totals {w}")
        if profile == "bounds":
            sessions = int(argv[argv.index("--sessions") + 1])
            if r["completed"] != 8 * sessions:
                problems.append(f"completed {r['completed']} of {8 * sessions}")
        return {k: r[k] for k in r if not isinstance(r[k], (dict, list))}, problems
    fail(f"unknown check {kind}")


def show(path):
    text = subprocess.run([profdata, "show", str(path)], capture_output=True, text=True, check=True).stdout
    fields = dict(re.findall(r"^(Total functions|Maximum function count|Maximum internal block count): (\d+)$",
                             text, re.M))
    return {k: int(v) for k, v in fields.items()}


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


shapes = []
for shape in manifest["training"]:
    sid = shape["id"]
    shape_out = out / "training" / sid
    prof_dir = work / "profraw" / sid
    shape_out.mkdir(parents=True)
    prof_dir.mkdir(parents=True)
    env = dict(os.environ, LLVM_PROFILE_FILE=str(prof_dir / "%p.profraw"))
    runs = []
    for index, run in enumerate(shape["runs"]):
        with tempfile.TemporaryDirectory(dir=work, prefix=f"{sid}-") as scratch:
            values = {"python": python, "bin": binary, "bin_pinned": str(work / "mqttiumd-pinned"),
                      "work": scratch, "out": str(shape_out), "broker_cpus": broker_cpus, "gen_cpus": gen_cpus}
            argv = [re.sub(r"\{([a-z_]+)\}", lambda m: values[m.group(1)], a) for a in run["argv"]]
            if run.get("taskset"):
                argv = ["taskset", "-c", gen_cpus, *argv]
            started = time.monotonic()
            print(f"  {sid} run {index}: {' '.join(argv)}", flush=True)
            proc = subprocess.run(argv, cwd=mq, env=env, capture_output=True, text=True)
            (shape_out / f"run-{index}.log").write_text(
                f"$ {' '.join(argv)}\n--- stdout\n{proc.stdout}\n--- stderr\n{proc.stderr}")
            if proc.returncode != 0:
                fail(f"{sid} run {index} exited {proc.returncode}; see {shape_out}/run-{index}.log")
            summary, problems = check(run["check"], argv, proc.stdout, shape_out)
            if problems:
                fail(f"{sid} run {index}: {'; '.join(problems)}")
            runs.append({"argv": argv, "seconds": round(time.monotonic() - started, 1), "summary": summary})
    raws = sorted(p for p in prof_dir.glob("*.profraw") if p.stat().st_size > 0)
    if not raws:
        fail(f"{sid} produced no profile data")
    shape_profile = out / "profiles" / f"{sid}.profdata"
    subprocess.run([profdata, "merge", "-o", str(shape_profile), *map(str, raws)], check=True)
    counts = show(shape_profile)
    if not counts.get("Total functions") or not counts.get("Maximum function count"):
        fail(f"{sid} produced an empty profile: {counts}")
    shapes.append({"id": sid, "weight": shape["weight"], "profraw_files": len(raws),
                   "profdata_sha256": sha256(shape_profile), **{k.lower().replace(" ", "_"): v
                   for k, v in counts.items()}, "runs": runs})
    print(f"  {sid}: {len(raws)} profraw, {counts}", flush=True)

stray = [p.name for p in default_dir.iterdir()]
if stray:
    fail(f"profiles outside the shape directories: {stray}")
largest = max(s["maximum_function_count"] for s in shapes)
for s in shapes:
    # Equalise every shape's maximum function count, then apply its weight.
    s["scaled_weight"] = max(1, round(s["weight"] * largest / s["maximum_function_count"]))
merged = out / "merged.profdata"
subprocess.run([profdata, "merge", "-o", str(merged),
                *(f"--weighted-input={s['scaled_weight']},{out / 'profiles' / (s['id'] + '.profdata')}"
                  for s in shapes)], check=True)
total = show(merged)
(work / "training.json").write_text(json.dumps({"shapes": shapes, "merged": total}, indent=2) + "\n")
print(f"  merged: {total}", flush=True)
PY
TRAIN_SECONDS=$SECONDS

# Stage 2.
RUSTFLAGS_USE="-Cprofile-use=$OUT/merged.profdata"
build_use() {
    "${clean_env[@]}" RUSTFLAGS="$RUSTFLAGS_USE" \
        cargo "${CARGO_ARGS[@]}" --target-dir "$1" > "$2" 2>&1 \
        || { tail -30 "$2" >&2; die "stage 2 build failed"; }
}
echo "build_pgo_dist: stage 2 (profile use), RUSTFLAGS=$RUSTFLAGS_USE"
SECONDS=0
build_use "$TARGET_ROOT/stage2" "$OUT/logs/stage2.log"
STAGE2_SECONDS=$SECONDS
cp "$TARGET_ROOT/stage2/dist/mqttiumd" "$OUT/mqttiumd"
REBUILD=None
if [ "$REBUILD_CHECK" = 1 ]; then
    echo "build_pgo_dist: rebuilding stage 2 in a fresh target directory"
    rm -rf "$TARGET_ROOT/stage2-rebuild"
    build_use "$TARGET_ROOT/stage2-rebuild" "$OUT/logs/stage2-rebuild.log"
    a=$(sha256sum < "$OUT/mqttiumd" | cut -d' ' -f1)
    b=$(sha256sum < "$TARGET_ROOT/stage2-rebuild/dist/mqttiumd" | cut -d' ' -f1)
    [ "$a" = "$b" ] || die "stage 2 is not reproducible: $a vs $b"
    REBUILD="\"identical ($b)\""
fi

"$PYTHON" - "$OUT" <<PY
import hashlib, json, platform, sys
from pathlib import Path
out = Path(sys.argv[1])
def sha(p):
    with open(p, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()
training = json.loads((out / "work/training.json").read_text())
cargo = ["cargo", *"${CARGO_ARGS[*]}".split()]
provenance = {
    "schema": "mqttiumd-pgo-provenance/1",
    "started_utc": "$STARTED",
    "revision": "$REVISION",
    "dirty": $( [ -n "$DIRTY" ] && echo True || echo False ),
    "toolchain": (out / "toolchain.txt").read_text(),
    "host": {"uname": " ".join(platform.uname()), "broker_cpus": "$BROKER_CPUS", "gen_cpus": "$GEN_CPUS"},
    "stage1": {"RUSTFLAGS": "$RUSTFLAGS_GEN", "cargo": cargo + ["--target-dir", "$TARGET_ROOT/stage1"],
               "seconds": $STAGE1_SECONDS, "instrumented_sha256": sha(out / "work/mqttiumd-instrumented")},
    "training": {**training, "seconds": $TRAIN_SECONDS},
    "stage2": {"RUSTFLAGS": "$RUSTFLAGS_USE", "cargo": cargo + ["--target-dir", "$TARGET_ROOT/stage2"],
               "seconds": $STAGE2_SECONDS, "rebuild_check": $REBUILD,
               "profile_warnings": sum("profile" in line.lower() and "warning" in line.lower()
                                       for line in (out / "logs/stage2.log").read_text().splitlines())},
    "sha256": {"mqttiumd": sha(out / "mqttiumd"), "merged.profdata": sha(out / "merged.profdata"),
               "manifest.json": sha(out / "manifest.json")},
}
(out / "PROVENANCE.json").write_text(json.dumps(provenance, indent=2) + "\n")
PY

if [ "$KEEP_TARGETS" = 0 ]; then rm -rf "$OUT/build"; fi
rm -rf "$WORK"
(cd "$OUT" && sha256sum mqttiumd merged.profdata manifest.json toolchain.txt PROVENANCE.json profiles/*.profdata > SHA256SUMS)
echo "build_pgo_dist: $OUT/mqttiumd"
cat "$OUT/SHA256SUMS"
