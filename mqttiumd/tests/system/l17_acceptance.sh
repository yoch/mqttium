#!/bin/bash
# Acceptance of Lot 17: an ordinary mosquitto.conf starts unmodified and
# Mosquitto's own clients work against it (mission docs/missions/L17-usable.md).
#
# The configurations of tests/system/l17/ are copied into a run directory,
# with the paths under /tmp/l17 and the ports 1883 and 8883 rewritten to the
# run's; nothing else of a configuration changes. Every check is a real
# mosquitto_pub, mosquitto_sub, mosquitto_passwd or openssl s_client call.
#
# Environment:
#   L17_BROKER      mqttiumd (default), mosquitto (the installed 2.1.4, at
#                   /usr/sbin/mosquitto), or both: runs the two in turn and
#                   prints the checks side by side
#   MQTTIUMD_BIN    the mqttiumd executable (unless L17_BROKER=mosquitto)
#   L17_DIR         the run directory (default: a new one under $TMPDIR)
#   L17_PLAIN_PORT  the port of `listener 1883` (default 1883; above 20000
#                   when Mosquitto runs)
#   L17_TLS_PORT    the port of `listener 8883` (default 8883; likewise)
#
# A check whose expected outcome differs between the brokers is a stated
# difference (the `stated` table below names the requirement that keeps it);
# it passes on each broker only with that broker's own outcome. The checks
# of `mqttiumd check-config` are not run against Mosquitto (n/a).
#
# Every client call is bounded (-W and timeout); every broker the script
# starts is stopped and reaped on exit. Exit status: 0 when every check run
# passed, 1 otherwise.
set -uo pipefail

here=$(cd "$(dirname "$0")" && pwd)
confs="$here/l17"
clients="$here/mosquitto_clients.py"
broker=${L17_BROKER:-mqttiumd}
dir=${L17_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/l17.XXXXXX")}
plain=${L17_PLAIN_PORT:-1883}
tls=${L17_TLS_PORT:-8883}
mkdir -p "$dir"

# The differences from Mosquitto 2.1.4 a check expects, with their requirement.
declare -A stated=(
  [edge-owner]="another user cannot resume or erase a stored session (conformity to the access rules a password file implies)"
  [edge-size-limit]="over message_size_limit: PUBACK 0x97 here; Mosquitto answers 0x95, not a PUBACK reason code in MQTT 5, which its own client rejects as a protocol error (conformity)"
  [minimal-persistent-serves]="the store is mqttiumd.sqlite here, never mosquitto.db: a Mosquitto database is never opened nor written (the lot's rule)"
  [mixed-name-unverified]="a user name sent on a listener without a password file, while another verifies names, is refused (0x87 / 5); Mosquitto admits it as that user: an identity is never accepted where it cannot be verified once the broker verifies identities, and never silently downgraded (higher standard)"
  [home-reload-remove-user]="a removed user's stored sessions are erased; Mosquitto keeps them for a later namesake (higher standard)"
)

if [ "$broker" = both ]; then
  for b in mqttiumd mosquitto; do
    L17_BROKER=$b L17_DIR="$dir/$b" bash "$0" > "$dir/$b.txt" 2>&1
    echo "$b: exit $? (output: $dir/$b.txt)"
  done
  declare -A on_m=() on_q=()
  names=()
  while IFS=$'\t' read -r name status; do names+=("$name"); on_m[$name]=$status; done < "$dir/mqttiumd/results"
  while IFS=$'\t' read -r name status; do on_q[$name]=$status; done < "$dir/mosquitto/results"
  bad=0
  printf '%-32s %-9s %-10s %s\n' check mqttiumd mosquitto "stated difference"
  for name in "${names[@]}"; do
    m=${on_m[$name]:-missing} q=${on_q[$name]:-missing}
    printf '%-32s %-9s %-10s %s\n' "$name" "$m" "$q" "${stated[$name]:-}"
    [ "$m" = PASS ] || bad=1
    case "$q" in PASS | n/a) ;; *) bad=1 ;; esac
  done
  exit $bad
fi

case "$broker" in
  mqttiumd) bin=${MQTTIUMD_BIN:?set MQTTIUMD_BIN to the mqttiumd executable} ;;
  mosquitto)
    bin=/usr/sbin/mosquitto
    if [ "$plain" -le 20000 ] || [ "$tls" -le 20000 ]; then
      echo "a Mosquitto run listens above port 20000" >&2
      exit 1
    fi
    ;;
  *) echo "L17_BROKER is mqttiumd, mosquitto or both" >&2; exit 1 ;;
esac
lan=$(python3 "$clients" lan) || { echo "no LAN address" >&2; exit 1; }

passed=() failed=() brokers=()
: > "$dir/results"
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

# check NAME FUNCTION: runs FUNCTION, its output in NAME.log.
check() {
  local name=$1 fn=$2 status
  if [ "$broker" = mosquitto ] && [[ "$name" == *-check-config ]]; then
    printf '%s\tn/a\n' "$name" >> "$dir/results"
    return
  fi
  if "$fn" > "$dir/$name.log" 2>&1; then passed+=("$name"); status=PASS; else failed+=("$name"); status=FAIL; fi
  printf '%s\t%s\n' "$name" "$status" >> "$dir/results"
}

render() { # render CONF: the run's copy of a configuration (a path under l17/)
  mkdir -p "$(dirname "$dir/$1")"
  sed -e "s#/tmp/l17#$dir#g" -e "s/^listener 1883/listener $plain/" -e "s/^listener 8883/listener $tls/" \
    "$confs/$1" > "$dir/$1"
  echo "$dir/$1"
}

start() { # start CONF: starts the broker on the run's copy, standard output and error apart
  local conf stem=${1%.conf}
  conf=$(render "$1")
  stem="$dir/${stem//\//-}"
  mkdir -p "$dir/home" "$dir/edge" "$dir/pkg/lib" "$dir/pkg/log"
  "$bin" -c "$conf" > "$stem.out" 2> "$stem.err" &
  brokers+=($!)
  for _ in $(seq 1 100); do
    (exec 3<>"/dev/tcp/127.0.0.1/$plain") 2>/dev/null && return 0
    kill -0 "${brokers[-1]}" 2>/dev/null || return 1
    sleep 0.1
  done
  return 1
}

# check_config CONF: ok, and nothing left for the command line to give (the file starts alone)
check_config() {
  "$bin" check-config "$1" | tee /dev/stderr |
    python3 -c 'import json, sys; d = json.load(sys.stdin); sys.exit(not (d["ok"] and not d["launch_requires"]))'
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

reload() { kill -HUP "${brokers[-1]}" && sleep 2 && kill -0 "${brokers[-1]}"; }

# gone PID SECONDS: the process ends within SECONDS.
gone() {
  local _
  for _ in $(seq 1 $(($2 * 10))); do kill -0 "$1" 2>/dev/null || return 0; sleep 0.1; done
  return 1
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

# Users written by mosquitto_passwd with its defaults ($7$, PBKDF2-SHA512).
hapw=ha-pw
users() {
  rm -f "$dir/passwd"
  hapw=ha-pw
  mosquitto_passwd -c -b "$dir/passwd" ha ha-pw && mosquitto_passwd -b "$dir/passwd" sensor s-pw &&
    grep -q '^ha:\$7\$' "$dir/passwd"
}

# --- the harness on a minimal configuration -----------------------------------
s0_smoke() {
  if [ "$broker" = mosquitto ]; then
    python3 "$clients" smoke --mosquitto --dir "$dir/smoke"
  else
    python3 "$clients" smoke --broker "$bin" --dir "$dir/smoke"
  fi
}

# --- home.conf: one listener on every interface, passwords --------------------
home_check_config() { check_config "$(render home.conf)"; }
home_start() { start home.conf; }
home_pid_file() { cat "$dir/home.pid" && [ "$(cat "$dir/home.pid")" = "${brokers[-1]}" ]; }
home_pubsub() {
  sub_receives "-h $lan -p $plain -u ha -P $hapw -t home/# -v -C 1" \
    "-h $lan -p $plain -u sensor -P s-pw -t home/kitchen/temp -m 21.5 -q 1" "home/kitchen/temp 21.5" &&
    timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u sensor -P s-pw -t home/kitchen/temp -m 21.6 -q 2 -r
}
home_log_file() { [ -s "$dir/home/mosquitto.log" ]; }
home_refusals() { # a wrong password, then no credentials: v5 0x87, 3.1.1 return code 5
  local v
  for v in mqttv311 mqttv5; do
    ! timeout 15 mosquitto_pub -V $v -h "$lan" -p "$plain" -u sensor -P bad -t x -m y 2> "$dir/refused-$v" || return 1
    ! timeout 15 mosquitto_pub -V $v -h "$lan" -p "$plain" -t x -m y 2>> "$dir/refused-$v" || return 1
    cat "$dir/refused-$v"
    [ "$(grep -ci 'not authori' "$dir/refused-$v")" = 2 ] || return 1
  done
}
home_empty_id() { # MQTT 5 without -i sends an empty ClientID: the broker assigns one
  timeout 20 mosquitto_sub -d -V mqttv5 -h "$lan" -p "$plain" -u ha -P "$hapw" -t home/fresh -C 1 -W 10 \
    > "$dir/empty-id" &
  local watcher=$!
  sleep 1
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u ha -P "$hapw" -t home/fresh -m fresh
  wait "$watcher"
  cat "$dir/empty-id"
  grep -q "^Client auto-.* received CONNACK (0)" "$dir/empty-id" && grep -qx fresh "$dir/empty-id"
}
home_will_qos0() {
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u ha -P "$hapw" -t 'home/status/#' -C 1 -W 10 > "$dir/watcher" &
  local watcher=$!
  sleep 1
  mosquitto_sub -h "$lan" -p "$plain" -u ha -P "$hapw" --will-topic home/status/ha --will-payload offline -t z &
  local client=$!
  sleep 1
  kill -KILL "$client"; wait "$client" 2>/dev/null
  wait "$watcher"
  grep -qx offline "$dir/watcher"
}
home_max_queued() { # max_queued_messages 1000: an offline session keeps 1000 of 1010
  # One connection publishes the 1010 (--repeat): `mosquitto_pub -l -q 1` drops its connection and stops
  # silently when acknowledgements take some milliseconds, against either broker.
  timeout 15 mosquitto_sub -d -h "$lan" -p "$plain" -u ha -P "$hapw" -c -i queued -q 1 -t home/queued -W 3 \
    > "$dir/queued-sub"
  grep -q "^Subscribed" "$dir/queued-sub" || return 1
  timeout 120 mosquitto_pub -d -h "$lan" -p "$plain" -u sensor -P s-pw -q 1 -t home/queued -m q --repeat 1010 \
    > "$dir/queued-pub" || return 1
  echo "published: $(grep -c "received PUBACK" "$dir/queued-pub") acknowledged"
  timeout 60 mosquitto_sub -h "$lan" -p "$plain" -u ha -P "$hapw" -c -i queued -q 1 -t home/queued -W 30 \
    > "$dir/queued"
  echo "received $(wc -l < "$dir/queued")"
  [ "$(grep -c "received PUBACK" "$dir/queued-pub")" = 1010 ] && [ "$(wc -l < "$dir/queued")" = 1000 ]
}
home_max_packet() { # max_packet_size 102400: a 150,000-byte PUBLISH is not delivered, in 3.1.1 or 5;
  # an MQTT 5 client is told the limit in the CONNACK and refuses to send it, ClientID given or assigned
  head -c 150000 /dev/zero | tr '\0' b > "$dir/150k.bin"
  timeout 20 mosquitto_sub -h "$lan" -p "$plain" -u ha -P "$hapw" -t 'home/big/#' -v -W 8 > "$dir/big" &
  local watcher=$!
  sleep 1
  timeout 15 mosquitto_pub -d -V mqttv311 -h "$lan" -p "$plain" -u sensor -P s-pw -t home/big/v3 -f "$dir/150k.bin"
  echo "3.1.1 exit $?"
  timeout 15 mosquitto_pub -d -V mqttv5 -i big5 -h "$lan" -p "$plain" -u sensor -P s-pw -q 1 -t home/big/v5 \
    -f "$dir/150k.bin" > "$dir/big-v5-id" 2>&1
  timeout 15 mosquitto_pub -d -V mqttv5 -h "$lan" -p "$plain" -u sensor -P s-pw -q 1 -t home/big/v5 \
    -f "$dir/150k.bin" > "$dir/big-v5-empty" 2>&1
  cat "$dir/big-v5-id" "$dir/big-v5-empty"
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u sensor -P s-pw -t home/big/small -m small
  wait "$watcher"
  cut -c 1-60 "$dir/big"
  ! grep -q "sending PUBLISH" "$dir/big-v5-id" && ! grep -q "sending PUBLISH" "$dir/big-v5-empty" &&
    [ "$(cat "$dir/big")" = "home/big/small small" ]
}
home_reload_user() { # a user added to the password file
  mosquitto_passwd -b "$dir/passwd" new n-pw && reload &&
    timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u new -P n-pw -t x -m y
}
home_reload_remove_user() { # removed: closed without its Will; its session erased here, kept in Mosquitto
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u new -P n-pw -c -i new-kept -q 1 -t home/kept -W 1
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u sensor -P s-pw -q 1 -t home/kept -m queued || return 1
  timeout 20 mosquitto_sub -h "$lan" -p "$plain" -u ha -P "$hapw" -t 'home/will/#' -W 8 > "$dir/removed-will" &
  local watcher=$!
  mosquitto_sub -d -h "$lan" -p "$plain" -u new -P n-pw -i new-live --will-topic home/will/new \
    --will-payload died -t z > "$dir/removed-live" 2>&1 &
  local live=$!
  sleep 1
  mosquitto_passwd -D "$dir/passwd" new && reload || return 1
  gone "$live" 5 || { kill -KILL "$live"; echo "the removed user's client is still connected"; return 1; }
  wait "$live"
  cat "$dir/removed-live"
  ! timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u new -P n-pw -t x -m y || return 1
  mosquitto_passwd -b "$dir/passwd" new n-pw && reload || return 1
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u new -P n-pw -c -i new-kept -q 1 -t home/kept -C 1 -W 3 \
    > "$dir/removed-session"
  wait "$watcher"
  echo "Will watcher: $(cat "$dir/removed-will")"
  echo "the session after the reload served: $(cat "$dir/removed-session")"
  [ ! -s "$dir/removed-will" ] || return 1
  if [ "$broker" = mosquitto ]; then grep -qx queued "$dir/removed-session"; else [ ! -s "$dir/removed-session" ]; fi
}
home_reload_password() { # a changed password closes the user's connection; the new one is required
  mosquitto_sub -d -h "$lan" -p "$plain" -u ha -P ha-pw -i ha-live -t home/pw > "$dir/pw-live" 2>&1 &
  local live=$!
  sleep 1
  mosquitto_passwd -b "$dir/passwd" ha ha-pw2 && reload || return 1
  gone "$live" 5 || { kill -KILL "$live"; echo "the client whose password changed is still connected"; return 1; }
  wait "$live"
  cat "$dir/pw-live"
  hapw=ha-pw2
  ! timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u ha -P ha-pw -t x -m y &&
    timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u ha -P ha-pw2 -t x -m y
}
home_restart() {
  stop_last && start home.conf &&
    timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u ha -P "$hapw" -t home/kitchen/temp -C 1 -W 5 | grep -qx 21.6
}

# --- edge.conf: plain TCP and TLS without client certificate, access rules ----
edge_check_config() { check_config "$(render edge.conf)"; }
edge_start() { start edge.conf; }
# edge.conf with a TLS handshake timeout not shorter than its CONNECT timeout:
# check-config and the start refuse it, naming both settings and their values.
edge_relation_check_config() {
  local conf message
  conf=$(render edge.conf)
  printf 'mqttiumd_tls_handshake_timeout 3\nmqttiumd_connect_timeout 3\n' | cat - "$conf" > "$dir/edge-relation.conf"
  message='mqttiumd_tls_handshake_timeout 3 s must be shorter than mqttiumd_connect_timeout 3 s on a broker with a TLS listener'
  ! "$bin" check-config "$dir/edge-relation.conf" > "$dir/edge-relation.json" || return 1
  cat "$dir/edge-relation.json"
  grep -q "$message" "$dir/edge-relation.json" || return 1
  timeout 10 "$bin" -c "$dir/edge-relation.conf" > /dev/null 2> "$dir/edge-relation.err"
  local code=$?
  echo "exit $code"; cat "$dir/edge-relation.err"
  [ $code -ne 0 ] && [ $code -ne 124 ] && grep -q "$message" "$dir/edge-relation.err"
}
edge_tls_receives_plain() {
  sub_receives "-h $lan -p $tls --cafile $dir/ca.crt -u ha -P ha-pw -t home/# -C 1" \
    "-h $lan -p $plain -u sensor -P s-pw -t home/hall/temp -m 19 -q 1" "19"
}
edge_tls() { # edge_tls 1.2|1.3: the TLS listener serves that version without client certificate
  local v=$1
  timeout 15 mosquitto_pub -h "$lan" -p "$tls" --cafile "$dir/ca.crt" --tls-version "tlsv$v" -u ha -P ha-pw \
    -t home/x -m 1 || return 1
  echo | timeout 15 openssl s_client -connect "$lan:$tls" "-tls${v/./_}" -CAfile "$dir/ca.crt" > "$dir/tls$v" 2>&1
  grep -E "Protocol|Verify return code|Cipher" "$dir/tls$v"
  grep -q "Verify return code: 0" "$dir/tls$v" && grep -Eq "Protocol *: TLSv$v" "$dir/tls$v"
}
edge_tls12() { edge_tls 1.2; }
edge_tls13() { edge_tls 1.3; }
edge_wide_subscription_granted() { # fact 1: granted, receives nothing it may not read
  timeout 15 mosquitto_sub -V mqttv5 -h "$lan" -p "$plain" -u sensor -P s-pw -t 'home/#' -C 1 -W 5 \
    > "$dir/wide" 2>&1 &
  local watcher=$!
  sleep 1
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u ha -P ha-pw -t home/hall/x -m 1
  wait "$watcher"
  cat "$dir/wide"
  ! grep -q "denied" "$dir/wide" && ! grep -qx 1 "$dir/wide"
}
edge_publish_refused_not_routed() { # answered 0x87, not routed, the connection kept
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u ha -P ha-pw -t 'home/hall/light' -C 1 -W 5 > "$dir/light" &
  local watcher=$!
  sleep 1
  timeout 15 mosquitto_pub -V mqttv5 -d -h "$lan" -p "$plain" -u sensor -P s-pw -t home/hall/light -m on -q 1 \
    > "$dir/refused" 2>&1
  wait "$watcher"
  cat "$dir/refused"
  grep -q "received PUBACK (Mid: 1, RC:135)" "$dir/refused" && grep -q "sending DISCONNECT" "$dir/refused" &&
    [ ! -s "$dir/light" ]
}
edge_deny() { # `topic deny home/private/#` in ha's section: ha reads home/# except that
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u ha -P ha-pw -t 'home/#' -v -W 5 > "$dir/deny" &
  local watcher=$!
  sleep 1
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u sensor -P s-pw -q 1 -t home/private/temp -m hidden
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u sensor -P s-pw -q 1 -t home/hall/temp -m shown
  wait "$watcher"
  cat "$dir/deny"
  [ "$(cat "$dir/deny")" = "home/hall/temp shown" ]
}
edge_pattern_user() { # `pattern readwrite devices/%u/#`: sensor's own tree, not ha's
  sub_receives "-h $lan -p $plain -u sensor -P s-pw -t devices/sensor/# -C 1" \
    "-h $lan -p $plain -u sensor -P s-pw -t devices/sensor/x -m 1" "1" || return 1
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u ha -P ha-pw -t 'devices/#' -v -W 4 > "$dir/pattern-ha" &
  local watcher=$!
  sleep 1
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u sensor -P s-pw -q 1 -t devices/sensor/y -m not-for-ha
  wait "$watcher"
  [ ! -s "$dir/pattern-ha" ]
}
edge_size_limit() { # message_size_limit 65536: answered, not routed, the connection kept
  head -c 70000 /dev/zero > "$dir/70k.bin"
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u ha -P ha-pw -t home/size/temp -v -W 6 > "$dir/size" &
  local watcher=$!
  sleep 1
  timeout 15 mosquitto_pub -d -V mqttv5 -h "$lan" -p "$plain" -u sensor -P s-pw -q 1 -t home/size/temp \
    -f "$dir/70k.bin" > "$dir/size-pub" 2>&1
  timeout 15 mosquitto_pub -d -V mqttv5 -h "$lan" -p "$plain" -u sensor -P s-pw -q 1 -t home/size/temp -m ok \
    >> "$dir/size-pub" 2>&1
  wait "$watcher"
  cat "$dir/size-pub" "$dir/size"
  if [ "$broker" = mosquitto ]; then # PUBACK 0x95: its client reports a protocol error and leaves
    grep -q "A network protocol error occurred" "$dir/size-pub" || return 1
  else
    grep -q "received PUBACK (Mid: 1, RC:151)" "$dir/size-pub" || return 1
  fi
  grep -q "received PUBACK (Mid: 1, RC:0)" "$dir/size-pub" && [ "$(grep -c "sending DISCONNECT" "$dir/size-pub")" = 2 ] &&
    [ "$(cat "$dir/size")" = "home/size/temp ok" ]
}
edge_owner() { # a session belongs to its user here; Mosquitto lets another user take it over
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u ha -P ha-pw -c -i shared -t 'home/#' -W 2 -C 1
  timeout 15 mosquitto_sub -h "$lan" -p "$plain" -u sensor -P s-pw -c -i shared -t 'home/#' -W 2 -C 1 \
    > "$dir/owner" 2>&1
  local code=$?
  echo "exit $code"; cat "$dir/owner"
  if [ "$broker" = mosquitto ]; then
    [ $code = 27 ] # timed out: connected and subscribed
  else
    [ $code != 0 ] && grep -qi "not authori" "$dir/owner"
  fi
}
edge_reload_rule() { # a widened rule: the subscription granted before now delivers
  timeout 30 mosquitto_sub -h "$lan" -p "$plain" -u sensor -P s-pw -t 'home/#' -C 1 -W 20 > "$dir/widen" &
  local watcher=$!
  sleep 1
  sed -i 's#^topic write home/+/temp#&\ntopic read home/\##' "$dir/acl"
  reload || return 1
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u ha -P ha-pw -t home/after -m reloaded
  wait "$watcher"
  grep -qx reloaded "$dir/widen"
}
edge_reload_narrow() { # a narrowed rule: ha stays connected and no longer reads what it lost
  timeout 30 mosquitto_sub -d -h "$lan" -p "$plain" -u ha -P ha-pw -i ha-narrow -t 'home/#' -W 8 \
    > "$dir/narrow" 2>&1 &
  local watcher=$!
  sleep 1
  sed -i 's#^topic readwrite home/\##topic readwrite home/kitchen/\##' "$dir/acl"
  reload || return 1
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u sensor -P s-pw -q 1 -t home/hall/temp -m lost
  timeout 15 mosquitto_pub -h "$lan" -p "$plain" -u sensor -P s-pw -q 1 -t home/kitchen/temp -m kept
  wait "$watcher"
  cat "$dir/narrow"
  [ "$(grep -c "sending CONNECT" "$dir/narrow")" = 1 ] && grep -qx kept "$dir/narrow" &&
    ! grep -qx lost "$dir/narrow"
}

# --- dev.conf: loopback, anonymous, log to standard output --------------------
dev_check_config() { check_config "$(render dev.conf)"; }
dev_start() { start dev.conf; }
dev_three() {
  timeout 20 mosquitto_sub -h 127.0.0.1 -p "$plain" -t '#' -v -C 3 -W 10 > "$dir/three" &
  local watcher=$!
  sleep 1
  timeout 15 mosquitto_pub -h 127.0.0.1 -p "$plain" -t a -m 1
  timeout 15 mosquitto_pub -V mqttv5 -h 127.0.0.1 -p "$plain" -t b -m 2 -q 2
  timeout 15 mosquitto_pub -h 127.0.0.1 -p "$plain" -u anyone -P x -t c -m 3 -q 1 -r
  wait "$watcher"
  grep -qx "a 1" "$dir/three" && grep -qx "b 2" "$dir/three" && grep -qx "c 3" "$dir/three"
}
dev_no_unverified_name_warning() { # no access file names a user: a claimed name gives nothing, no warning
  ! grep "any client can claim" "$dir/dev.err"
}
dev_not_on_lan() { ! timeout 15 mosquitto_pub -h "$lan" -p "$plain" -t a -m 1; }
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
dev_log_stdout() { # log_dest stdout: the log is on standard output
  head -5 "$dir/dev.out"
  [ -s "$dir/dev.out" ]
}

# --- minimal.conf: the smallest ordinary configuration, no persistence line ---
minimal_check_config() { check_config "$(render minimal.conf)"; }
minimal_start() { start minimal.conf; }
minimal_pubsub() { sub_receives "-h 127.0.0.1 -p $plain -t m -C 1" "-h 127.0.0.1 -p $plain -t m -m 1" "1"; }
minimal_persistent_check_config() { check_config "$(render minimal-persistent.conf)"; }
minimal_persistent_serves() { # persistence true without a location: the store in the working directory
  mkdir -p "$dir/cwd" && pushd "$dir/cwd" > /dev/null && start minimal-persistent.conf
  local started=$?
  popd > /dev/null
  [ $started -eq 0 ] && minimal_pubsub && stop_last || return 1
  ls -l "$dir/cwd"
  if [ "$broker" = mosquitto ]; then
    [ -f "$dir/cwd/mosquitto.db" ]
  else # a store of its own name; a Mosquitto database is never opened
    [ -f "$dir/cwd/mqttiumd.sqlite" ]
  fi
}

minimal_persistent_store_private() { # the store's file is the broker user's alone (0600), as Mosquitto's
  local store="$dir/cwd/mqttiumd.sqlite"
  [ "$broker" = mosquitto ] && store="$dir/cwd/mosquitto.db"
  stat -c '%a %n' "$store" && [ "$(stat -c %a "$store")" = 600 ]
}

# --- a refusal to start: its reason, without the command line's usage text ----
refusal_without_usage() {
  printf 'listener %s 127.0.0.1\nallow_anonymous true\nno_such_directive 1\n' "$plain" > "$dir/refused.conf"
  timeout 10 "$bin" -c "$dir/refused.conf" > /dev/null 2> "$dir/refused.err"
  local code=$?
  echo "exit $code"; cat "$dir/refused.err"
  [ $code -ne 0 ] && [ $code -ne 124 ] && grep -q no_such_directive "$dir/refused.err" &&
    ! grep -qi "usage:" "$dir/refused.err"
}

# --- mixed.conf: a listener without a password file beside one that has it ---
mixed_start() { start mixed.conf; }
mixed_name_unverified() { # a user name sent where it cannot be verified: refused here, admitted by Mosquitto
  local v code
  for v in mqttv311 mqttv5; do
    timeout 15 mosquitto_pub -V $v -h 127.0.0.1 -p "$plain" -u ha -t x -m y 2> "$dir/unverified-$v"
    code=$?
    echo "$v exit $code"; cat "$dir/unverified-$v"
    if [ "$broker" = mosquitto ]; then
      [ $code = 0 ] || return 1
    else
      [ $code != 0 ] && grep -qi "not authori" "$dir/unverified-$v" || return 1
    fi
  done
  [ "$broker" = mosquitto ] || grep "a CONNECT that carries a user name is refused" "$dir/mixed.err"
}
mixed_anonymous() { timeout 15 mosquitto_pub -h 127.0.0.1 -p "$plain" -t x -m y; }
mixed_verified() { timeout 15 mosquitto_pub -h 127.0.0.1 -p "$tls" -u ha -P ha-pw -t x -m y; }

# --- bounds.conf: persistent_client_expiration 2s, max_keepalive 10 ----------
bounds_start() { start bounds.conf; }
bounds_session_expires() { # a 3.1.1 session kept while it is young, gone 4 s after its client left
  # (-k 10: max_keepalive refuses a 3.1.1 client that asks more, and the clients ask 60 by default)
  timeout 15 mosquitto_sub -V mqttv311 -k 10 -h 127.0.0.1 -p "$plain" -c -i pce -q 1 -t pce/t -W 1
  timeout 15 mosquitto_pub -k 10 -h 127.0.0.1 -p "$plain" -q 1 -t pce/t -m kept || return 1
  timeout 15 mosquitto_sub -V mqttv311 -k 10 -h 127.0.0.1 -p "$plain" -c -i pce -q 1 -t pce/t -C 1 -W 3 > "$dir/pce-young"
  sleep 4
  timeout 15 mosquitto_pub -k 10 -h 127.0.0.1 -p "$plain" -q 1 -t pce/t -m lost || return 1
  timeout 15 mosquitto_sub -V mqttv311 -k 10 -h 127.0.0.1 -p "$plain" -c -i pce -q 1 -t pce/other -W 3 > "$dir/pce-old"
  echo "young: $(cat "$dir/pce-young"); old: $(cat "$dir/pce-old")"
  grep -qx kept "$dir/pce-young" && [ ! -s "$dir/pce-old" ]
}
bounds_max_keepalive() { # 3.1.1 asking 60 > 10: refused; 10: served; MQTT 5 asking 60: served (told 10)
  timeout 15 mosquitto_sub -V mqttv311 -h 127.0.0.1 -p "$plain" -k 60 -t k -W 2 > "$dir/k60" 2>&1
  local refused=$?
  timeout 15 mosquitto_sub -V mqttv311 -h 127.0.0.1 -p "$plain" -k 10 -t k -W 2 > "$dir/k10" 2>&1
  local served=$?
  timeout 15 mosquitto_sub -V mqttv5 -h 127.0.0.1 -p "$plain" -k 60 -t k -W 2 > "$dir/k60v5" 2>&1
  local served5=$?
  echo "3.1.1 -k 60: exit $refused; -k 10: exit $served; v5 -k 60: exit $served5"
  cat "$dir/k60"
  [ $refused != 0 ] && [ $refused != 27 ] && [ $served = 27 ] && [ $served5 = 27 ]
}

# --- pkg/: the Debian package's layout, a main file and include_dir conf.d ----
pkg_check_config() { render pkg/conf.d/local.conf > /dev/null && check_config "$(render pkg/mosquitto.conf)"; }
pkg_start() { render pkg/conf.d/local.conf > /dev/null && start pkg/mosquitto.conf; }
pkg_pubsub() {
  sub_receives "-h $lan -p $plain -t pkg/# -v -C 1" "-h $lan -p $plain -t pkg/x -m 1 -q 1" "pkg/x 1" &&
    [ -s "$dir/pkg/log/mosquitto.log" ]
}

check s0-smoke s0_smoke

users > "$dir/users.log" 2>&1 || { echo "mosquitto_passwd failed" >&2; exit 1; }
check home-check-config home_check_config
check home-start home_start
check home-pid-file home_pid_file
check home-pubsub home_pubsub
check home-log-file home_log_file
check home-refusals home_refusals
check home-empty-id home_empty_id
check home-will-qos0 home_will_qos0
check home-max-queued home_max_queued
check home-max-packet home_max_packet
check home-reload-user home_reload_user
check home-reload-remove-user home_reload_remove_user
check home-reload-password home_reload_password
check home-restart home_restart
stop_all

{ users && cp "$confs/acl" "$dir/acl" && chmod 600 "$dir/acl" && bash "$confs/certificates.sh" "$dir" "$lan"; } \
  > "$dir/edge-files.log" 2>&1 || { echo "the files of edge.conf failed" >&2; exit 1; }
check edge-check-config edge_check_config
check edge-start edge_start
check edge-tls-receives-plain edge_tls_receives_plain
check edge-tls12 edge_tls12
check edge-tls13 edge_tls13
check edge-wide-subscription-granted edge_wide_subscription_granted
check edge-publish-refused-not-routed edge_publish_refused_not_routed
check edge-deny edge_deny
check edge-pattern-user edge_pattern_user
check edge-size-limit edge_size_limit
check edge-owner edge_owner
check edge-reload-rule edge_reload_rule
check edge-reload-narrow edge_reload_narrow
stop_all
check edge-relation-check-config edge_relation_check_config

check dev-check-config dev_check_config
check dev-start dev_start
check dev-no-unverified-name-warning dev_no_unverified_name_warning
check dev-three dev_three
check dev-not-on-lan dev_not_on_lan
check dev-will-qos2 dev_will_qos2
check dev-log-stdout dev_log_stdout
stop_all

check minimal-check-config minimal_check_config
check minimal-start minimal_start
check minimal-pubsub minimal_pubsub
stop_all
check minimal-persistent-check-config minimal_persistent_check_config
check minimal-persistent-serves minimal_persistent_serves
check minimal-persistent-store-private minimal_persistent_store_private
stop_all

check refusal-without-usage refusal_without_usage

users > "$dir/users.log" 2>&1 || { echo "mosquitto_passwd failed" >&2; exit 1; }
check mixed-start mixed_start
check mixed-name-unverified mixed_name_unverified
check mixed-anonymous mixed_anonymous
check mixed-verified mixed_verified
stop_all

check bounds-start bounds_start
check bounds-session-expires bounds_session_expires
check bounds-max-keepalive bounds_max_keepalive
stop_all

check pkg-check-config pkg_check_config
check pkg-start pkg_start
check pkg-pubsub pkg_pubsub
stop_all

echo "broker: $broker; run directory: $dir"
for c in "${passed[@]}"; do echo "PASS $c"; done
for c in "${failed[@]}"; do echo "FAIL $c (log: $dir/$c.log)"; done
[ ${#failed[@]} -eq 0 ]
