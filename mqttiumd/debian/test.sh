#!/usr/bin/env bash
# debian/test.sh PACKAGE: installs the package and plays what its user does with
# it, to the purge. As root, on a machine to throw away afterwards, with systemd,
# mosquitto-clients and nothing on port 1883.
set -euo pipefail

package="$(realpath "${1:?usage: debian/test.sh PACKAGE}")"
folder="$(mktemp -d)"
trap 'rm -rf "$folder"' EXIT

fail() {
	echo "FAILED: $*" >&2
	systemctl status mqttiumd --no-pager >&2 || true
	journalctl --unit mqttiumd --no-pager --lines 50 >&2 || true
	exit 1
}

property() { systemctl show --property "$1" --value mqttiumd; }

keeps() {
	local value
	value="$(mosquitto_sub -t kept -C 1 -W 10)" || true
	[ "$value" = "$1" ] || fail "the retained value is '$value', not '$1'"
}

echo "== an installation starts nothing"
apt-get install --yes "$package"
[ "$(systemctl is-enabled mqttiumd)" = disabled ] || fail "the service is enabled"
[ "$(property ActiveState)" = inactive ] || fail "the service is started"

echo "== started, it serves as its own account"
systemctl start mqttiumd
mosquitto_pub -q 1 -r -t kept -m installed
keeps installed
[ "$(ps -o user= -p "$(property MainPID)")" = mqttiumd ] || fail "not its own account"
[ "$(stat -c '%U %a' /var/lib/mqttiumd)" = "mqttiumd 750" ] || fail "others read the store"

echo "== a mistake fails the reload, and the broker goes on"
echo "no_such_option 1" >/etc/mqttiumd/conf.d/wrong.conf
if systemctl reload mqttiumd; then fail "the reload hides the mistake"; fi
keeps installed

echo "== a start with the mistake ends at once"
if systemctl restart mqttiumd; then fail "a wrong configuration starts"; fi
sleep 5
[ "$(property ExecMainStatus)" = 78 ] || fail "the status is $(property ExecMainStatus)"
[ "$(property ActiveState)" = failed ] || fail "the service is tried again"
rm /etc/mqttiumd/conf.d/wrong.conf
systemctl start mqttiumd
keeps installed

echo "== killed, it starts again"
before="$(property MainPID)"
systemctl kill --signal KILL mqttiumd
for _ in $(seq 100); do
	[ "$(property ActiveState)" = active ] && [ "$(property MainPID)" != "$before" ] && break
	sleep 0.1
done
keeps installed

echo "== an upgrade keeps the configuration and the store, and starts it again"
echo "# a line of the administrator" >>/etc/mqttiumd/mqttiumd.conf
dpkg-deb --raw-extract "$package" "$folder/newer"
sed -i 's/^Version: .*/&+newer/' "$folder/newer/DEBIAN/control"
dpkg-deb --build "$folder/newer" "$folder/newer.deb"
chmod 755 "$folder"
before="$(property MainPID)"
apt-get install --yes "$folder/newer.deb"
[ "$(property ActiveState)" = active ] || fail "stopped by the upgrade"
[ "$(property MainPID)" != "$before" ] || fail "the old program still runs"
grep -q "a line of the administrator" /etc/mqttiumd/mqttiumd.conf || fail "the file changed"
keeps installed

echo "== removed, it leaves the configuration and the store; purged, nothing"
apt-get remove --yes mqttiumd
[ "$(property ActiveState)" != active ] || fail "it still runs"
[ -e /etc/mqttiumd/mqttiumd.conf ] || fail "the configuration left"
[ -n "$(ls /var/lib/mqttiumd)" ] || fail "the store left"
apt-get purge --yes mqttiumd
for left in /etc/mqttiumd /var/lib/mqttiumd /var/log/mqttiumd; do
	[ ! -e "$left" ] || fail "$left is left"
done

echo "OK"
