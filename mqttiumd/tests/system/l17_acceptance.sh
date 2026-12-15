#!/bin/bash
# Acceptance of Lot 17: an ordinary mosquitto.conf starts unmodified and
# Mosquitto's own clients work against it (mission docs/missions/L17-usable.md).
#
# The configurations of tests/system/l17/ are copied into a run
# directory, with the paths under /tmp/l17 and the ports 1883 and 8883
# rewritten to the run's; nothing else of a configuration changes.
#
# Environment:
#   MQTTIUMD_BIN    the mqttiumd executable (required)
#   L17_DIR         the run directory (default: a new one under $TMPDIR)
#   L17_PLAIN_PORT  the port of `listener 1883` (default 1883)
#   L17_TLS_PORT    the port of `listener 8883` (default 8883)
#   L17_INTEGRATED  the slices integrated, e.g. "A B C" (default: none);
#                   a check that needs another slice is listed as skipped
#
# Every client call is bounded (-W and timeout); every broker the script
# starts is stopped and reaped on exit. Exit status: 0 when every check run
# passed, 1 otherwise.
set -uo pipefail

here=$(cd "$(dirname "$0")" && pwd)
confs="$here/l17"
clients="$here/mosquitto_clients.py"
bin=${MQTTIUMD_BIN:?set MQTTIUMD_BIN to the mqttiumd executable}
dir=${L17_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/l17.XXXXXX")}
plain=${L17_PLAIN_PORT:-1883}
tls=${L17_TLS_PORT:-8883}
integrated=" ${L17_INTEGRATED:-} "
lan=$(python3 "$clients" lan) || { echo "no LAN address" >&2; exit 1; }
mkdir -p "$dir"

passed=() failed=() skipped=() brokers=()
cleanup() {
  local pid
  for pid in "${brokers[@]}"; do
    kill -TERM "$pid" 2>/dev/null
    timeout 10 tail --pid="$pid" -f /dev/null 2>/dev/null || kill -KILL "$pid" 2>/dev/null
    wait "$pid" 2>/dev/null
  done
  jobs -p | xargs -r kill -KILL 2>/dev/null
  wait 2>/dev/null
}
trap cleanup EXIT

# check NAME "SLICES" FUNCTION: runs FUNCTION when every slice is integrated.
check() {
  local name=$1 slices=$2 fn=$3 s missing=""
  for s in $slices; do
    case "$integrated" in *" $s "*) ;; *) missing+=" $s";; esac
  done
  if [ -n "$missing" ]; then
    skipped+=("$name (needs slice${missing})")
    return
  fi
  if "$fn" > "$dir/$name.log" 2>&1; then passed+=("$name"); else failed+=("$name"); fi
}

render() { # render CONF: the run's copy of a configuration
  sed -e "s#/tmp/l17#$dir#g" -e "s/^listener 1883/listener $plain/" -e "s/^listener 8883/listener $tls/" \
    "$confs/$1" > "$dir/$1"
  echo "$dir/$1"
}

start() { # start CONF: starts mqttiumd on the run's copy
  local conf
  conf=$(render "$1")
  mkdir -p "$dir/home" "$dir/edge"
  "$bin" -c "$conf" > "$dir/${1%.conf}.out" 2>&1 &
  brokers+=($!)
  for _ in $(seq 1 100); do
    (exec 3<>"/dev/tcp/127.0.0.1/$plain") 2>/dev/null && return 0
    kill -0 "${brokers[-1]}" 2>/dev/null || return 1
    sleep 0.1
  done
  return 1
}

stop_all() {
  while [ ${#brokers[@]} -gt 0 ]; do stop_last; done
}

stop_last() {
  local pid=${brokers[-1]}
  kill -TERM "$pid" 2>/dev/null
  timeout 10 tail --pid="$pid" -f /dev/null 2>/dev/null || kill -KILL "$pid"
  wait "$pid" 2>/dev/null
  unset 'brokers[-1]'
}

# sub_receives "SUB ARGS" "PUB ARGS" EXPECTED: a bounded subscriber prints
# EXPECTED after the publisher (repeated until it does) sent it.
sub_receives() {
  local out
  out=$(python3 - "$clients" "$1" "$2" <<'PY'
import shlex, sys
sys.path.insert(0, sys.argv[1].rsplit("/", 1)[0])
import mosquitto_clients as m
with m.Processes() as p:
    code, out, err = m.pub_until_received(p, shlex.split(sys.argv[2]), shlex.split(sys.argv[3]), wait=10)
print(out, end="")
sys.exit(code)
PY
)
  echo "$out"
  [[ "$out" == *"$3"* ]]
}

users() {
  rm -f "$dir/passwd"
  mosquitto_passwd -c -b "$dir/passwd" ha ha-pw && mosquitto_passwd -b "$dir/passwd" sensor s-pw
}

# --- S0: the harness against today's broker ---------------------------------
s0_smoke() {
  python3 "$clients" smoke --broker "$bin" --dir "$dir/smoke"
}

# --- minimal.conf, minimal-persistent.conf: files that name no store --------
minimal_check_config() {
  local conf
  for conf in minimal.conf minimal-persistent.conf; do
    "$bin" check-config "$(render $conf)" | tee /dev/stderr |
      python3 -c 'import json,sys; r=json.load(sys.stdin); sys.exit(not (r["ok"] and r["launch_requires"] == []))' ||
      return 1
  done
}
minimal_pubsub() {
  sub_receives "-h 127.0.0.1 -p $plain -t m/# -v -C 1" "-h 127.0.0.1 -p $plain -t m/x -m 1 -q 1" "m/x 1"
}
minimal_serves() { # in memory: no store file
  start minimal.conf && minimal_pubsub && stop_last && ! ls "$dir"/*.sqlite 2>/dev/null
}
minimal_persistent_serves() { # the store in the broker's working directory
  mkdir -p "$dir/cwd" && pushd "$dir/cwd" > /dev/null && start minimal-persistent.conf
  local started=$?
  popd > /dev/null
  [ $started -eq 0 ] && minimal_pubsub && stop_last && [ -f "$dir/cwd/mosquitto.db.mqttiumd.sqlite" ]
}

# --- home.conf ---------------------------------------------------------------
home_check_config() { "$bin" check-config "$(render home.conf)" | tee /dev/stderr | grep -Eq '"ok": ?true'; }
home_start() { users && start home.conf; }
home_pubsub() {
  sub_receives "-h $lan -p $plain -u ha -P ha-pw -t home/# -v -C 1" \
    "-h $lan -p $plain -u sensor -P s-pw -t home/kitchen/temp -m 21.5 -q 1" "home/kitchen/temp 21.5" &&
    timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u sensor -P s-pw -t home/kitchen/temp -m 21.6 -q 2 -r
}
home_refusals() {
  ! timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u sensor -P bad -t x -m y &&
    ! timeout 15 mosquitto_pub -h "$lan" -p "$plain" -t x -m y
}
home_empty_id() {
  sub_receives "-V mqttv5 -h $lan -p $plain -u ha -P ha-pw -t home/# -C 1" \
    "-h $lan -p $plain -u ha -P ha-pw -t home/fresh -m 1" "1"
}
home_will_qos0() {
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u ha -P ha-pw -t 'home/status/#' -C 1 -W 10 > "$dir/watcher" &
  local watcher=$!
  sleep 1
  mosquitto_sub -h "$lan" -p "$plain" -u ha -P ha-pw --will-topic home/status/ha --will-payload offline -t z &
  local client=$!
  sleep 1
  kill -KILL "$client"; wait "$client" 2>/dev/null
  wait "$watcher"
  grep -qx offline "$dir/watcher"
}
home_reload_user() {
  mosquitto_passwd -b "$dir/passwd" new n-pw && kill -HUP "$(cat "$dir/home.pid")" && sleep 1 &&
    kill -0 "$(cat "$dir/home.pid")" &&
    timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u new -P n-pw -t x -m y
}
home_restart() {
  stop_last && start home.conf &&
    timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u ha -P ha-pw -t home/kitchen/temp -C 1 -W 5 | grep -qx 21.6
}

# --- edge.conf ---------------------------------------------------------------
edge_check_config() { "$bin" check-config "$(render edge.conf)" | tee /dev/stderr | grep -Eq '"ok": ?true'; }
edge_start() {
  users && cp "$confs/acl" "$dir/acl" && bash "$confs/certificates.sh" "$dir" "$lan" && start edge.conf
}
edge_tls_receives_plain() {
  sub_receives "-h $lan -p $tls --cafile $dir/ca.crt -u ha -P ha-pw -t home/# -C 1" \
    "-h $lan -p $plain -u sensor -P s-pw -t home/hall/temp -m 19 -q 1" "19"
}
edge_wide_subscription_granted() { # fact 1: granted, receives nothing it may not read
  timeout 15 mosquitto_sub -V mqttv5 -h "$lan" -p "$plain" -u sensor -P s-pw -t 'home/#' -C 1 -W 5 \
    > "$dir/wide" 2>&1 &
  local watcher=$!
  sleep 1
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u ha -P ha-pw -t home/hall/x -m 1
  wait "$watcher"
  ! grep -q "denied" "$dir/wide" && ! grep -qx 1 "$dir/wide"
}
edge_publish_refused_not_routed() {
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u ha -P ha-pw -t 'home/hall/light' -C 1 -W 5 > "$dir/light" &
  local watcher=$!
  sleep 1
  timeout 15 mosquitto_pub -V mqttv5 -d -h "$lan" -p "$plain" -u sensor -P s-pw -t home/hall/light -m on -q 1 \
    > "$dir/refused" 2>&1
  wait "$watcher"
  grep -q "0x87\|reason code 135\|not authori" "$dir/refused" && [ ! -s "$dir/light" ]
}
edge_pattern_user() {
  sub_receives "-h $lan -p $plain -u sensor -P s-pw -t devices/sensor/# -C 1" \
    "-h $lan -p $plain -u sensor -P s-pw -t devices/sensor/x -m 1" "1"
}
edge_tls12() {
  timeout 15 mosquitto_pub -h "$lan" -p "$tls" --cafile "$dir/ca.crt" --tls-version tlsv1.2 -u ha -P ha-pw \
    -t home/x -m 1 &&
    echo | timeout 15 openssl s_client -connect "$lan:$tls" -tls1_2 -CAfile "$dir/ca.crt" 2>&1 |
    grep -q "Verify return code: 0"
}
edge_owner() {
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u ha -P ha-pw -c -i shared -t 'home/#' -W 2 -C 1
  ! timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u sensor -P s-pw -c -i shared -t 'home/#' -W 2 -C 1
}
edge_reload_rule() {
  timeout 30 mosquitto_sub -h "$lan" -p "$plain" -u sensor -P s-pw -t 'home/#' -C 1 -W 20 > "$dir/narrow" &
  local watcher=$!
  sleep 1
  sed -i 's#^topic write home/+/temp#&\ntopic read home/\##' "$dir/acl"
  kill -HUP "${brokers[-1]}"
  sleep 2
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u ha -P ha-pw -t home/after -m reloaded
  wait "$watcher"
  grep -qx reloaded "$dir/narrow"
}

# --- dev.conf ----------------------------------------------------------------
dev_check_config() { "$bin" check-config "$(render dev.conf)" | tee /dev/stderr | grep -Eq '"ok": ?true'; }
dev_three() {
  start dev.conf || return 1
  timeout 20 mosquitto_sub -h 127.0.0.1 -p "$plain" -t '#' -v -C 3 -W 10 > "$dir/three" &
  local watcher=$!
  sleep 1
  timeout 15 mosquitto_pub -h 127.0.0.1 -p "$plain" -t a -m 1
  timeout 15 mosquitto_pub -V mqttv5 -h 127.0.0.1 -p "$plain" -t b -m 2 -q 2
  timeout 15 mosquitto_pub -h 127.0.0.1 -p "$plain" -u anyone -P x -t c -m 3 -q 1 -r
  wait "$watcher"
  grep -qx "a 1" "$dir/three" && grep -qx "b 2" "$dir/three" && grep -qx "c 3" "$dir/three"
}
dev_will_qos2() {
  timeout 20 mosquitto_sub -h 127.0.0.1 -p "$plain" -q 2 -t dev/w -C 1 -W 10 > "$dir/devwill" &
  local watcher=$!
  sleep 1
  mosquitto_sub -V mqttv5 -h 127.0.0.1 -p "$plain" --will-topic dev/w --will-qos 2 --will-payload bye -t q &
  local client=$!
  sleep 1
  kill -KILL "$client"; wait "$client" 2>/dev/null
  wait "$watcher"
  grep -qx bye "$dir/devwill"
}

check s0-smoke "" s0_smoke

check minimal-check-config "" minimal_check_config
check minimal-serves "" minimal_serves
check minimal-persistent-serves "" minimal_persistent_serves

check home-check-config "C D E" home_check_config
check home-start "C D E" home_start
check home-pubsub "C D E" home_pubsub
check home-refusals "C D E" home_refusals
check home-empty-id "C D E" home_empty_id
check home-will-qos0 "A C D E" home_will_qos0
check home-reload-user "C D E" home_reload_user
check home-restart "C D E" home_restart
stop_all

check edge-check-config "B C D E" edge_check_config
check edge-start "B C D E" edge_start
check edge-tls-receives-plain "B C D E" edge_tls_receives_plain
check edge-wide-subscription-granted "B C D E" edge_wide_subscription_granted
check edge-publish-refused-not-routed "B C D E" edge_publish_refused_not_routed
check edge-pattern-user "B C D E" edge_pattern_user
check edge-tls12 "B C D E" edge_tls12
check edge-owner "A B C D E" edge_owner
check edge-reload-rule "B C D E" edge_reload_rule

stop_all

check dev-check-config "E" dev_check_config
check dev-three "D E" dev_three
check dev-will-qos2 "A D E" dev_will_qos2

echo "run directory: $dir"
for c in "${passed[@]}"; do echo "PASS $c"; done
for c in "${failed[@]}"; do echo "FAIL $c (log: $dir/$c.log)"; done
for c in "${skipped[@]}"; do echo "SKIP $c"; done
[ ${#failed[@]} -eq 0 ]
