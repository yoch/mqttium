//! The schema of version 26. Every table is `STRICT`; identities and 64-bit
//! values are 8-byte big-endian BLOBs (32 bytes for an operation-scoped
//! identity, 16 for an exchange, 24 for an opening attempt); large BLOBs
//! come last in their row. A content is the one row a number leads to
//! (`contents`).

/// `PRAGMA user_version` of the schema below. Any other version is
/// refused before anything is written.
pub const SCHEMA_VERSION: i64 = 26;

/// The format named in `meta`.
pub const FORMAT: &str = "mqttiumd-store-sqlite";

/// The tables. [`INDEXES`] completes the schema.
pub const TABLES: &str = "
CREATE TABLE meta (
    one INTEGER PRIMARY KEY CHECK (one = 1),
    format TEXT NOT NULL,
    incarnation BLOB NOT NULL CHECK (length(incarnation) = 8),
    last_opened BLOB NOT NULL CHECK (length(last_opened) = 8),
    opened_by BLOB CHECK (opened_by IS NULL OR length(opened_by) = 24),
    collected_through BLOB NOT NULL CHECK (length(collected_through) = 8),
    revision BLOB NOT NULL CHECK (length(revision) = 8),
    next_session BLOB NOT NULL CHECK (length(next_session) = 8),
    route_revision BLOB NOT NULL CHECK (length(route_revision) = 8),
    limit_stored_budget BLOB NOT NULL CHECK (length(limit_stored_budget) = 8),
    limit_retained_budget BLOB NOT NULL CHECK (length(limit_retained_budget) = 8),
    limit_wills_budget BLOB NOT NULL CHECK (length(limit_wills_budget) = 8),
    limit_references BLOB NOT NULL CHECK (length(limit_references) = 8),
    limit_will_references BLOB NOT NULL CHECK (length(limit_will_references) = 8),
    limit_exchange_slots BLOB NOT NULL CHECK (length(limit_exchange_slots) = 8),
    limit_receipt_slots BLOB NOT NULL CHECK (length(limit_receipt_slots) = 8),
    limit_control_receipts BLOB NOT NULL CHECK (length(limit_control_receipts) = 8),
    max_targets_per_admission BLOB NOT NULL CHECK (length(max_targets_per_admission) = 8),
    max_topic_bytes BLOB NOT NULL CHECK (length(max_topic_bytes) = 8),
    max_payload_bytes BLOB NOT NULL CHECK (length(max_payload_bytes) = 8),
    max_sessions BLOB NOT NULL CHECK (length(max_sessions) = 8),
    max_subscriptions BLOB NOT NULL CHECK (length(max_subscriptions) = 8),
    max_subscriptions_per_session BLOB NOT NULL
        CHECK (length(max_subscriptions_per_session) = 8),
    max_route_targets BLOB NOT NULL CHECK (length(max_route_targets) = 8),
    max_retained_topics BLOB NOT NULL CHECK (length(max_retained_topics) = 8),
    max_wills BLOB NOT NULL CHECK (length(max_wills) = 8),
    budget_msg_overhead BLOB NOT NULL CHECK (length(budget_msg_overhead) = 8),
    budget_extra_recipient BLOB NOT NULL CHECK (length(budget_extra_recipient) = 8),
    used_payload_bytes BLOB NOT NULL CHECK (length(used_payload_bytes) = 8),
    used_payloads BLOB NOT NULL CHECK (length(used_payloads) = 8),
    used_publication_bytes BLOB NOT NULL CHECK (length(used_publication_bytes) = 8),
    used_references BLOB NOT NULL CHECK (length(used_references) = 8),
    used_exchange_slots BLOB NOT NULL CHECK (length(used_exchange_slots) = 8),
    used_receipt_slots BLOB NOT NULL CHECK (length(used_receipt_slots) = 8),
    used_wills BLOB NOT NULL CHECK (length(used_wills) = 8),
    used_will_bytes BLOB NOT NULL CHECK (length(used_will_bytes) = 8),
    used_retained BLOB NOT NULL CHECK (length(used_retained) = 8),
    used_retained_bytes BLOB NOT NULL CHECK (length(used_retained_bytes) = 8),
    used_kept BLOB NOT NULL CHECK (length(used_kept) = 8),
    used_kept_bytes BLOB NOT NULL CHECK (length(used_kept_bytes) = 8)
) STRICT;

CREATE TABLE sessions (
    id BLOB PRIMARY KEY CHECK (length(id) = 8),
    revision BLOB NOT NULL CHECK (length(revision) = 8),
    state INTEGER NOT NULL,
    expiry INTEGER NOT NULL,
    opened_by BLOB CHECK (opened_by IS NULL OR length(opened_by) = 32),
    detached_by BLOB CHECK (detached_by IS NULL OR length(detached_by) = 32),
    deadline BLOB CHECK (deadline IS NULL OR length(deadline) = 8),
    owner BLOB CHECK (owner IS NULL OR length(owner) <= 1024),
    client_id BLOB NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE wills (
    id BLOB PRIMARY KEY CHECK (length(id)=32),
    session BLOB NOT NULL CHECK (length(session)=8),
    state INTEGER NOT NULL,
    retain INTEGER NOT NULL,
    qos INTEGER NOT NULL CHECK (qos IN (0, 1, 2)),
    owner BLOB CHECK (owner IS NULL OR length(owner) <= 1024),
    client_id BLOB NOT NULL,
    topic BLOB NOT NULL,
    payload BLOB NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE session_clock (
    one INTEGER PRIMARY KEY CHECK (one = 1),
    domain BLOB NOT NULL CHECK (length(domain) = 32),
    tick BLOB NOT NULL CHECK (length(tick) = 8),
    civil BLOB NOT NULL CHECK (length(civil) = 8),
    logical BLOB NOT NULL CHECK (length(logical) = 8)
) STRICT;

CREATE TABLE routes (
    topic BLOB NOT NULL,
    position BLOB NOT NULL CHECK (length(position) = 8),
    session BLOB NOT NULL CHECK (length(session) = 8),
    qos INTEGER NOT NULL,
    options INTEGER NOT NULL DEFAULT 0,
    sub_id INTEGER CHECK (sub_id IS NULL OR sub_id BETWEEN 1 AND 268435455),
    PRIMARY KEY (topic, position)
) STRICT, WITHOUT ROWID;

CREATE TABLE operations (
    id BLOB PRIMARY KEY CHECK (length(id) = 32),
    decision INTEGER NOT NULL,
    publication BLOB CHECK (publication IS NULL OR length(publication) = 32),
    exchange BLOB CHECK (exchange IS NULL OR length(exchange) = 16),
    reason INTEGER,
    resource INTEGER,
    recipe BLOB NOT NULL,
    facts BLOB CHECK (facts IS NULL OR length(facts) <= 96)
) STRICT, WITHOUT ROWID;

CREATE TABLE fences (
    id BLOB PRIMARY KEY CHECK (length(id) = 32)
) STRICT, WITHOUT ROWID;

CREATE TABLE receipt_origins (
    epoch BLOB NOT NULL CHECK (length(epoch) = 8),
    owner BLOB NOT NULL CHECK (length(owner) = 8),
    consumed_through BLOB NOT NULL CHECK (length(consumed_through) = 8),
    publication_through BLOB NOT NULL CHECK (length(publication_through) = 8),
    payload_through BLOB NOT NULL CHECK (length(payload_through) = 8),
    PRIMARY KEY (epoch, owner)
) STRICT, WITHOUT ROWID;

CREATE TABLE publications (
    id BLOB PRIMARY KEY CHECK (length(id) = 32),
    operation BLOB NOT NULL CHECK (length(operation) = 32),
    source BLOB NOT NULL CHECK (length(source) = 8),
    qos INTEGER NOT NULL,
    retain INTEGER NOT NULL CHECK (retain IN (0, 1)),
    payload BLOB NOT NULL CHECK (length(payload) = 32),
    content INTEGER,
    retained_version BLOB CHECK (retained_version IS NULL OR length(retained_version) = 32),
    expiry_from BLOB,
    expiry_interval INTEGER,
    topic BLOB NOT NULL,
    properties BLOB CHECK (properties IS NULL OR length(properties) > 0),
    CHECK ((expiry_from IS NULL AND expiry_interval IS NULL) OR
           (typeof(expiry_from) = 'blob' AND length(expiry_from) = 8 AND
            typeof(expiry_interval) = 'integer' AND expiry_interval >= 0 AND expiry_interval <= 4294967295))
) STRICT, WITHOUT ROWID;

CREATE TABLE retained (
    topic BLOB PRIMARY KEY,
    publication BLOB NOT NULL CHECK(length(publication)=32),
    stored_rev BLOB NOT NULL CHECK (length(stored_rev) = 8),
    producer_client_id BLOB NOT NULL,
    producer_owner BLOB CHECK (producer_owner IS NULL OR length(producer_owner) <= 1024)
) STRICT, WITHOUT ROWID;

CREATE TABLE kept (
    ended_rev BLOB PRIMARY KEY CHECK (length(ended_rev) = 8),
    topic BLOB NOT NULL,
    publication BLOB NOT NULL CHECK(length(publication)=32),
    stored_rev BLOB NOT NULL CHECK (length(stored_rev) = 8),
    producer_client_id BLOB NOT NULL,
    producer_owner BLOB CHECK (producer_owner IS NULL OR length(producer_owner) <= 1024)
) STRICT, WITHOUT ROWID;

CREATE TABLE payloads (
    number INTEGER PRIMARY KEY,
    id BLOB NOT NULL CHECK (length(id) = 32),
    refs BLOB NOT NULL CHECK (length(refs) = 8),
    bytes BLOB NOT NULL
) STRICT;

CREATE TABLE obligations (
    publication BLOB NOT NULL CHECK (length(publication) = 32),
    idx INTEGER NOT NULL CHECK (idx >= 0 AND idx <= 4294967295),
    target BLOB NOT NULL CHECK (length(target) = 8),
    target_revision BLOB NOT NULL CHECK (length(target_revision) = 8),
    qos INTEGER NOT NULL,
    cause INTEGER NOT NULL,
    retain INTEGER NOT NULL DEFAULT 0,
    phase INTEGER NOT NULL,
    order_rev BLOB NOT NULL CHECK (length(order_rev) = 8),
    sub_ids BLOB CHECK (sub_ids IS NULL OR length(sub_ids) BETWEEN 2 AND 640),
    PRIMARY KEY (publication, idx)
) STRICT, WITHOUT ROWID;

CREATE TABLE outbound (
    publication BLOB NOT NULL CHECK(length(publication)=32),
    idx INTEGER NOT NULL CHECK(idx>=0 AND idx<=4294967295),
    target BLOB NOT NULL CHECK(length(target)=8),
    target_revision BLOB NOT NULL CHECK(length(target_revision)=8),
    packet_id INTEGER NOT NULL CHECK(packet_id>=1 AND packet_id<=65535),
    claim BLOB NOT NULL CHECK(length(claim)=32),
    PRIMARY KEY(publication,idx),
    UNIQUE(target,packet_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE inbound (
    session BLOB NOT NULL CHECK (length(session) = 8),
    packet_id INTEGER NOT NULL CHECK (packet_id >= 1 AND packet_id <= 65535),
    exchange BLOB NOT NULL CHECK (length(exchange) = 16),
    publication BLOB NOT NULL CHECK (length(publication) = 32),
    phase INTEGER NOT NULL,
    digest BLOB NOT NULL CHECK (length(digest) = 8),
    PRIMARY KEY (session, packet_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE replay_streams (
    session BLOB NOT NULL CHECK (length(session) = 8),
    cutoff_rev BLOB NOT NULL CHECK (length(cutoff_rev) = 8),
    change INTEGER NOT NULL CHECK (change BETWEEN 0 AND 7),
    qos INTEGER NOT NULL,
    options INTEGER NOT NULL,
    sub_id INTEGER CHECK (sub_id IS NULL OR sub_id BETWEEN 1 AND 268435455),
    filter BLOB NOT NULL CHECK (length(filter) BETWEEN 1 AND 65535),
    after_topic BLOB CHECK (after_topic IS NULL OR length(after_topic) BETWEEN 1 AND 65535),
    PRIMARY KEY (session, cutoff_rev, change)
) STRICT, WITHOUT ROWID;
";

/// The secondary indexes. An image creates them after its rows.
pub const INDEXES: &str = "
CREATE INDEX sessions_by_client ON sessions (client_id);
CREATE INDEX wills_by_client ON wills (client_id);
CREATE INDEX wills_by_session ON wills (session);
CREATE INDEX wills_pending ON wills (id) WHERE state = 2;
CREATE INDEX routes_by_session ON routes (session);
CREATE INDEX obligations_by_target_order ON obligations (target, order_rev, publication, idx);
";
