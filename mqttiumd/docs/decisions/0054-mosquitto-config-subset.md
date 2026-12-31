# Record 0054: Native `mosquitto.conf` subset reader and static checker

Status: **Accepted** (27 November 2026, by the repository owner after the validation of `9dfd568`, report 0043; proposed on 22 November 2026).

Amended 26 December 2026, by the project owner (the range of `max_connections`;
`max_inflight_messages` is a setting).
Amended 26 December 2026, by the project owner (what is read since; the
level of `log_type`; a start without a file).
Amended 31 December 2026, by the project owner (what a start does with the
journal it finds).

## Context

`mqttiumd` previously accepted configuration exclusively through command-line
flags, while ADR 0042 provided an external cutover kit bound to a historical
commit. Operators migrating from Mosquitto need a native `-c`/`--config PATH`
loader and an offline `mqttiumd check-config PATH` verifier that honour
CFG-001, CFG-002, CFG-006, and SEC-005 without silently ignoring unknown or
security-weakening directives.

## Decision

1. **Bounded native parser (`mqttiumd::config`)**:
   - Reads UTF-8 configuration files up to 256 KiB, at most 4,096 total lines,
     and at most 64 `*.conf` files from non-nested `include_dir` directories
     loaded in deterministic lexicographical order. Symlinks and cycles are
     refused.
   - Assigns every encountered directive exactly one `DirectiveStatus`
     (`Equivalent`, `Translated`, `RestartRequired`, or `Blocking`) together
     with file path, line number, and diagnostic reason (`CFG-001`).
   - Any `Blocking` directive or cross-directive validation error aborts
     startup before opening any socket or SQLite database (`CFG-002`).
2. **Supported Mosquitto subset**:
   - Network: single `listener PORT [BIND_IP]` (or legacy `port`/`bind_address`),
     `protocol mqtt`, `max_connections` (`-1`, the limits of the broker alone, or
     `1..=1000000`), `max_packet_size` (`0` or `ANNOUNCED_PACKET_BYTES`),
     `max_inflight_messages` (1 to 256, record 0060; `0` and a larger value
     are 256), `max_qos 2`, `retain_available true`.
   - Durability (`CFG-006`, `DUR-001`, `DUR-002`): `persistence true` translates
     explicitly to `StorageMode::Durable` (highlighting per-commit WAL
     durability/cost differences vs Mosquitto periodic snapshots);
     `persistence false` translates explicitly to pure in-memory
     `StorageMode::Volatile { snapshot_interval: None }` (never reading or
     overwriting existing DB files, leaving `autosave_interval` inactive, and
     refusing contradictions with `mqttiumd_storage_mode durable`, non-zero
     `mqttiumd_snapshot_interval`, or `mqttiumd_existing_db true`);
     `persistence_location`, `persistence_file`, and `autosave_interval`
     (mapped to periodic atomic SQLite snapshot interval only when
     `mqttiumd_storage_mode volatile` is explicitly chosen without
     `persistence false`, explicitly flagged as not a proven loss bound in
     Durable mode).
   - Security (`SEC-005`): TLS listeners require `certfile`, `keyfile`, `cafile`,
     `require_certificate true`, and `mqttiumd_identities` (with optional
     `tls_version tlsv1.3` and `use_identity_as_username true`). Plain
     `allow_anonymous true` is permitted only on loopback addresses without TLS;
     an explicit `listener` (or legacy `port`/`bind_address`) omitting
     `allow_anonymous` defaults to `allow_anonymous false` (Mosquitto 2.x) and
     is therefore refused unless TLS 1.3 mTLS is configured.
     `password_file`, `acl_file`, `psk_*`, `plugin`, `require_certificate false`,
     non-TLS `1.3` versions, websockets, bridging directives, multi-listener
     configs, and all unknown directives are explicitly `Blocking`.
     Of these, `password_file`, `acl_file`, the plugin form of both,
     `require_certificate false`, TLS 1.2, several listeners and WebSocket
     (`protocol websockets`) are read since; the
     [migration page](../migration-from-mosquitto.md) has the list in force.
   - Observability: `log_dest file PATH` and `log_type` map to JSONL events
     path and `Level::Ops`/`Level::Detail` (record 0083). Consecutive startups
     on the same event journal acquire an exclusive non-blocking lock on the
     prior segment, refusing concurrent overlap with another live broker or
     with active database paths, and add it at the end of `.previous`; they
     put it in the place of `.previous`, atomically, when both are longer
     together than one segment, when either is not a whole journal that the
     broker alone can read, or when the lines cannot all be added.
   - Native extensions (`Equivalent`): `mqttiumd_db`, `mqttiumd_existing_db`,
     `mqttiumd_storage_mode`, `mqttiumd_snapshot_interval`, `mqttiumd_events`,
     `mqttiumd_event_level`, `mqttiumd_identities`, `mqttiumd_io_threads`.
3. **CLI surface**:
   - `mqttiumd check-config PATH` prints the JSON directive report and exits
     `0` if valid or `2` if any directive or cross-check is blocking.
     The report names in `launch_requires` the options a launch with this
     file alone still needs (`--db`, `--events`): a valid file may leave the
     database and the event journal to the command line, and `-c PATH` alone
     is then refused (added after the external audit of `47e1d12`, report
     0034).
   - `mqttiumd -c PATH` / `--config PATH` loads the validated configuration
     before applying explicit CLI overrides.
   - `mqttiumd` without a file and without an option of its own (`-v`, `-q`,
     `-d` and `-p PORT` are Mosquitto's) starts as `mosquitto` does without a
     file: 1883 on 127.0.0.1 and ::1, anonymous clients, a store in memory. One
     line on standard error says it. Before, it was refused, since no store was
     named. A command line with an option of this broker still names its store.

## Consequences

- Operators can validate and run supported Mosquitto configurations directly
  with `mqttiumd check-config` and `mqttiumd -c`, with zero silent fallback
  or ignored directives.
