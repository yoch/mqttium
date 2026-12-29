#!/bin/sh
# As the image of Mosquitto does: a data folder that comes from the host is
# given to the account of the broker, or to PUID and PGID.
set -e

if [ "$(id -u)" = 0 ] && [ -d /mosquitto/data ]; then
	chown -R "${PUID:-1883}:${PGID:-1883}" /mosquitto/data || true
fi

exec "$@"
