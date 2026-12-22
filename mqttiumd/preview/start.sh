#!/bin/sh
# Preserve the same database between starts; create a new log directory each time.
# The quotas are printed from what the broker itself announces once ready (its
# stored_messages_limit, will_capabilities and ready events), never from a copy kept in this script.
set -eu
preview_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
preview_data=${1:-"$PWD/mqttiumd-data"}
preview_listen=${MQTTIUMD_LISTEN:-127.0.0.1:1883}
mkdir -p -- "$preview_data/logs"
preview_run=$(mktemp -d "$preview_data/logs/run.XXXXXXXX")
preview_events=$preview_run/events.jsonl
printf '%s\n' "mqttiumd local MQTT 5 preview" "listen=$preview_listen" "database=$preview_data/broker.sqlite" "events=$preview_events" "profile: MQTT5 input QoS0/1/2, output QoS0/1, +/#, retained, Message Expiry, No Local, Will QoS1 optional Retain delay0; no authentication/TLS" "clock recognition, expiry quarantine and readiness: see session_clock_anchor, message_expiry_clock and ready events"
# After the exec below this shell's process is the broker: the watcher reads
# its events until it is ready, or until it has ended without being ready.
preview_broker=$$
(
    preview_field() {
        printf '%s\n' "$1" | sed -n "s/.*\"$2\":\"\{0,1\}\([^\",}]*\).*/\1/p"
    }
    while kill -0 "$preview_broker" 2>/dev/null; do
        preview_ready=$(grep -m 1 '"kind":"ready"' "$preview_events" 2>/dev/null || true)
        if [ -n "$preview_ready" ]; then
            preview_will=$(grep -m 1 '"kind":"will_capabilities"' "$preview_events" 2>/dev/null || true)
            preview_quotas=
            for preview_pair in sessions:max_sessions connections:max_connections \
                subscriptions:max_subscriptions destinations/publication:max_targets \
                receipts:receipt_slots payload_bytes:max_payload_bytes \
                retained_topics:retained_topics; do
                preview_value=$(preview_field "$preview_ready" "${preview_pair#*:}")
                if [ -n "$preview_value" ]; then
                    preview_quotas="$preview_quotas ${preview_pair%%:*}=$preview_value"
                fi
            done
            preview_value=$(preview_field "$preview_will" max_will_intents)
            if [ -n "$preview_value" ]; then
                preview_quotas="$preview_quotas will_intents=$preview_value"
            fi
            preview_stored=$(grep -m 1 '"kind":"stored_messages_limit"' "$preview_events" 2>/dev/null || true)
            for preview_name in stored_bytes retained_bytes will_bytes; do
                preview_value=$(preview_field "$preview_stored" "$preview_name")
                if [ -n "$preview_value" ]; then
                    preview_quotas="$preview_quotas $preview_name=$preview_value"
                fi
            done
            printf '%s\n' "ready address=$(preview_field "$preview_ready" address)" \
                "quotas announced by the broker:$preview_quotas"
            exit 0
        fi
        sleep 0.2 2>/dev/null || sleep 1
    done
) &
exec "$preview_dir/mqttiumd" --listen "$preview_listen" --db "$preview_data/broker.sqlite" --events "$preview_events"
