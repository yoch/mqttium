#!/usr/bin/env bash
# container/test.sh IMAGE: plays the image as those who come from
# `eclipse-mosquitto` run theirs.
set -euo pipefail

image="${1:?usage: container/test.sh IMAGE}"
name="mqttiumd-test-$$"
folder="$(mktemp -d)"
clean() {
	docker rm --force --volumes "$name" >/dev/null 2>&1 || true
	docker volume rm --force "$name" >/dev/null 2>&1 || true
	# The broker's account owns what it wrote there.
	docker run --rm --volume "$folder:/folder" --entrypoint /bin/sh "$image" \
		-c 'rm -rf /folder/*' || true
	rm -rf "$folder"
}
trap clean EXIT

fail() {
	echo "FAILED: $*" >&2
	docker logs "$name" >&2 || true
	exit 1
}

start() { docker run --detach --name "$name" "$@" >/dev/null; }

serves() {
	for _ in $(seq 100); do
		if docker exec "$name" mosquitto_pub -t ready -m 1 2>/dev/null; then return; fi
		sleep 0.1
	done
	fail "the broker does not serve"
}

keeps() {
	local value
	value="$(docker exec "$name" mosquitto_sub -t kept -C 1 -W 10)" || true
	[ "$value" = "$1" ] || fail "the retained value is '$value', not '$1'"
}

# `docker stop` waits 10 seconds, then kills.
stops() {
	docker stop "$name" >/dev/null
	local status
	status="$(docker inspect --format '{{.State.ExitCode}}' "$name")"
	[ "$status" = 0 ] || fail "the stop ended with $status"
}

echo "== the image alone"
start "$image"
serves
docker exec "$name" mosquitto_pub -r -t kept -m alone
keeps alone
[ "$(docker exec "$name" stat -c %u /proc/1)" = 1883 ] || fail "the broker is not uid 1883"
stops
docker rm --volumes "$name" >/dev/null

echo "== the file without a password that Mosquitto's image has"
start "$image" mosquitto -c /mosquitto-no-auth.conf
serves
stops
docker rm --volumes "$name" >/dev/null

echo "== a configuration and folders of the host"
mkdir "$folder/config" "$folder/data" "$folder/log"
chmod 755 "$folder"
chmod 777 "$folder/log"
cat >"$folder/config/mosquitto.conf" <<'CONF'
listener 1883
allow_anonymous true
persistence true
persistence_location /mosquitto/data/
log_dest file /mosquitto/log/mosquitto.log
CONF
start --volume "$folder/config:/mosquitto/config" --volume "$folder/data:/mosquitto/data" \
	--volume "$folder/log:/mosquitto/log" "$image"
serves
docker exec "$name" mosquitto_pub -q 1 -r -t kept -m stopped
stops
docker start "$name" >/dev/null
serves
keeps stopped
docker exec "$name" mosquitto_pub -q 1 -r -t kept -m killed
docker kill "$name" >/dev/null
docker start "$name" >/dev/null
serves
keeps killed
[ -s "$folder/log/mosquitto.log" ] || fail "no log file"
stops
docker rm --volumes "$name" >/dev/null

echo "== a volume, and an account chosen by --user"
start --user 1883:1883 --volume "$name:/mosquitto/data" \
	--volume "$folder/config:/mosquitto/config" --volume "$folder/log:/mosquitto/log" "$image"
serves
docker exec "$name" mosquitto_pub -q 1 -r -t kept -m volume
stops
docker start "$name" >/dev/null
serves
keeps volume
stops

echo "OK"
