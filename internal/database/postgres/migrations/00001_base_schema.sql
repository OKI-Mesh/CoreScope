-- +goose Up
CREATE EXTENSION IF NOT EXISTS postgis;

CREATE TABLE IF NOT EXISTS nodes (
    id                      INTEGER GENERATED ALWAYS AS IDENTITY UNIQUE,
    public_key              TEXT PRIMARY KEY CONSTRAINT nodes_public_key_lowercase CHECK (public_key = lower(public_key)),
    name                    TEXT,
    role                    TEXT CONSTRAINT nodes_role_valid CHECK (role IN ('repeater', 'companion', 'room', 'sensor')),
    lat                     DOUBLE PRECISION,
    lon                     DOUBLE PRECISION,
    last_seen               TIMESTAMPTZ NOT NULL,
    first_seen              TIMESTAMPTZ NOT NULL,
    advert_count            INTEGER NOT NULL DEFAULT 0,
    foreign_advert          BOOLEAN NOT NULL DEFAULT false,
    default_scope           TEXT,
    multibyte_sup           INTEGER NOT NULL DEFAULT 0 CONSTRAINT nodes_multibyte_sup_valid CHECK (multibyte_sup IN (0,1,2)),
    multibyte_evidence      TEXT,
    -- The node's position as a geography point, for containment and distance.
    geom                    geography(POINT, 4326) GENERATED ALWAYS AS (
        CASE WHEN lat IS NOT NULL AND lon IS NOT NULL THEN ST_SetSRID(ST_MakePoint(lon, lat), 4326)::geography END) STORED
);

-- Surrogate id replaces SQLite's implicit rowid (which observer_idx used to
-- reference). Sequence-backed, so a deleted observer's id is never reissued.
-- pubkey is the real-world identifier (was `id TEXT PRIMARY KEY` in SQLite).
CREATE TABLE IF NOT EXISTS observers (
    id                     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pubkey                 TEXT NOT NULL UNIQUE CHECK (pubkey = lower(pubkey) AND pubkey <> ''),
    name                   TEXT,
    last_seen              TIMESTAMPTZ NOT NULL,
    first_seen             TIMESTAMPTZ NOT NULL,
    packet_count           BIGINT NOT NULL DEFAULT 0,
    model                  TEXT,
    firmware               TEXT,
    client_version         TEXT,
    radio                  TEXT,
    battery_mv             BIGINT,
    uptime_secs            BIGINT,
    noise_floor            DOUBLE PRECISION,
    inactive               BOOLEAN NOT NULL DEFAULT false,
    last_packet_at         TIMESTAMPTZ,
    raw_hex                TEXT,
    clock_skew_seconds     INTEGER,
    clock_skew_count_24h   INTEGER NOT NULL DEFAULT 0,
    clock_last_naive_at    TIMESTAMPTZ,
    iata                   TEXT CONSTRAINT observers_iata_normalized CHECK (iata = upper(btrim(iata)) AND iata <> ''),
    can_relay              BOOLEAN NOT NULL DEFAULT true,
    can_relay_seen         BOOLEAN NOT NULL DEFAULT false
);

-- Every region name a transmission has been matched to, with when. The ingestor
-- adds a name here before it stores the first transmission under it, and
-- transmissions.scope_name refers to this table. The reference can be deferred so
-- the one-time load from SQLite can add the names after the transmissions.
CREATE TABLE IF NOT EXISTS scopes (
    scope_name  TEXT PRIMARY KEY CHECK (scope_name <> ''),
    first_seen  TIMESTAMPTZ NOT NULL,
    last_seen   TIMESTAMPTZ NOT NULL,
    CHECK (last_seen >= first_seen)
);

-- The scope of a transmission as the rollup tables and the API keep it: NULL for
-- a packet that carries no scope, the region name for a matched one, and '' for
-- a transport-scoped packet whose region could not be named.
CREATE OR REPLACE FUNCTION scope_key(scope_name TEXT, scope_match TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE PARALLEL SAFE
RETURN CASE WHEN scope_match IS NULL THEN NULL ELSE COALESCE(scope_name, '') END;

-- transmission table and related indexes
-- route_type/payload_type: -1 is the explicit "unknown" sentinel (was NULL on
-- a *int in Go). from_pubkey is the full key of the originating node, set only
-- when the payload carries one; it goes NULL if that node is deleted.
-- last_seen is when the transmission was last heard and is never NULL: it
-- starts at first_seen and only moves forward.
CREATE TABLE IF NOT EXISTS transmissions (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    raw_hex            BYTEA NOT NULL,
    hash               TEXT NOT NULL UNIQUE,
    first_seen         TIMESTAMPTZ NOT NULL,
    route_type         INTEGER NOT NULL DEFAULT -1 CHECK (route_type IN (-1,0,1,2,3)),
    payload_type       INTEGER NOT NULL DEFAULT -1,
    payload_version    INTEGER NOT NULL DEFAULT 0,
    decoded_json       TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    from_pubkey        TEXT REFERENCES nodes(public_key) ON DELETE SET NULL,
    channel_hash       TEXT,
    channel_encrypted  BOOLEAN NOT NULL DEFAULT false,
    -- The region the transport code matched, NULL when the packet carries no
    -- scope or its region could not be named (see scope_match).
    scope_name         TEXT REFERENCES scopes(scope_name) DEFERRABLE INITIALLY IMMEDIATE,
    -- How the transport code was decided: NULL for a packet without a scope;
    -- 'unique' (one key produced the code) or 'explicit-over-derived' (several
    -- did and exactly one was configured by the operator) name a region;
    -- 'none' (no key produced it) or 'ambiguous' (several did, no winner) leave
    -- the region unnamed.
    scope_match        TEXT,
    last_seen          TIMESTAMPTZ NOT NULL,
    code1              TEXT,
    code2              TEXT,
    -- Path hash size in bytes (1 to 3), read from the path byte of the frame:
    -- bits 6 and 7 hold size - 1. The path byte is at offset 5 for transport
    -- routes (0 and 3, which carry four transport-code bytes after the header)
    -- and at offset 1 otherwise. NULL when the route is unknown, the frame is
    -- too short, or the size is the reserved 4 (the decoder rejects it).
    hash_size          SMALLINT GENERATED ALWAYS AS (
        CASE WHEN route_type = -1 THEN NULL
             WHEN octet_length(raw_hex) <= (CASE WHEN route_type IN (0, 3) THEN 5 ELSE 1 END) THEN NULL
             ELSE NULLIF((get_byte(raw_hex, CASE WHEN route_type IN (0, 3) THEN 5 ELSE 1 END) >> 6) + 1, 4)
        END) STORED,
    CONSTRAINT tx_channel_encrypted_needs_hash CHECK (NOT channel_encrypted OR channel_hash IS NOT NULL),
    CONSTRAINT tx_scope_needs_transport_route CHECK (scope_match IS NULL OR route_type IN (0, 3)),
    CONSTRAINT tx_scope_match_values CHECK (scope_match IS NULL OR scope_match IN ('unique', 'explicit-over-derived', 'none', 'ambiguous')),
    CONSTRAINT tx_scope_name_matches_outcome CHECK ((scope_name IS NOT NULL) = COALESCE(scope_match IN ('unique', 'explicit-over-derived'), false))
);

CREATE INDEX IF NOT EXISTS idx_transmissions_first_seen ON transmissions (first_seen);
CREATE INDEX IF NOT EXISTS idx_transmissions_type_time  ON transmissions (payload_type, first_seen DESC);
CREATE INDEX IF NOT EXISTS idx_transmissions_from_pubkey_time ON transmissions (from_pubkey, first_seen DESC) WHERE from_pubkey IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_tx_channel ON transmissions (channel_hash, channel_encrypted, first_seen DESC) WHERE payload_type = 5;
CREATE INDEX IF NOT EXISTS idx_tx_scope_name   ON transmissions (scope_name)   WHERE scope_name IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_tx_scope_unnamed ON transmissions (first_seen) WHERE scope_match IN ('none', 'ambiguous');

-- Mobile client RX coverage: a roaming companion = a mobile observer with a
-- moving GPS position, so it gets its own table rather than observations.
CREATE TABLE IF NOT EXISTS client_receptions (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rx_pubkey     TEXT NOT NULL,
    heard_key     TEXT NOT NULL,
    heard_keylen  INTEGER NOT NULL,
    rssi          INTEGER,
    snr           DOUBLE PRECISION,
    lat           DOUBLE PRECISION NOT NULL,
    lon           DOUBLE PRECISION NOT NULL,
    pos_acc_m     DOUBLE PRECISION,
    rx_at         TIMESTAMPTZ NOT NULL,
    ingested_at   TIMESTAMPTZ NOT NULL,
    src           TEXT NOT NULL,
    UNIQUE (rx_pubkey, heard_key, rx_at)
);

CREATE TABLE IF NOT EXISTS client_observers (
    pubkey     TEXT PRIMARY KEY,
    name       TEXT,
    last_seen  TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS observations (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transmission_id  BIGINT NOT NULL REFERENCES transmissions(id) ON DELETE CASCADE,
    observer_idx     BIGINT REFERENCES observers(id),
    direction        TEXT,
    snr              DOUBLE PRECISION,
    rssi             DOUBLE PRECISION,
    score            DOUBLE PRECISION,
    path_hash        TEXT,
    timestamp        TIMESTAMPTZ NOT NULL,
    hop_prefixes     TEXT[] NOT NULL DEFAULT '{}'
        CONSTRAINT observations_hop_prefixes_hex_lowercase CHECK (hop_prefixes::text ~ '^\{([0-9a-f]+(,[0-9a-f]+)*)?\}$'),
    hop_nodes        INTEGER[] NOT NULL DEFAULT '{}'
        CONSTRAINT observations_hop_nodes_length CHECK (cardinality(hop_nodes) IN (0, cardinality(hop_prefixes)))
);

-- ANALYZE misjudges transmission_id: it estimated 37 thousand distinct values
-- where the production snapshot has about four million. The planner then priced
-- every lookup of one day's observations by transmission_id at about 1,400 rows
-- instead of 13 and chose a scan of the whole table: the rollup took about 100
-- seconds per day, against 0.5 seconds with the index. A negative n_distinct is
-- a fraction of the row count; about 13 observations per transmission is 0.077
-- distinct values per row. The setting survives ANALYZE.
ALTER TABLE observations ALTER COLUMN transmission_id SET (n_distinct = -0.077);

CREATE TABLE IF NOT EXISTS observation_frames (
    observation_id  BIGINT PRIMARY KEY REFERENCES observations(id) ON DELETE CASCADE,
    frame           BYTEA NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_observations_hop_prefixes ON observations USING GIN (hop_prefixes);
-- Serves "observations whose path contains this node": hop_nodes @> ARRAY[id].
-- `= ANY(hop_nodes)` cannot use it. 0 marks an unresolved hop and never matches a node id.
CREATE INDEX IF NOT EXISTS idx_observations_hop_nodes ON observations USING GIN (hop_nodes);

CREATE INDEX IF NOT EXISTS idx_observations_timestamp
    ON observations (timestamp);
CREATE INDEX IF NOT EXISTS idx_observations_tx_ts
    ON observations (transmission_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_observations_observer_idx_timestamp
    ON observations (observer_idx, timestamp);
CREATE UNIQUE INDEX IF NOT EXISTS idx_observations_dedup
    ON observations (transmission_id, observer_idx, COALESCE(path_hash, '')) NULLS NOT DISTINCT;

CREATE TABLE IF NOT EXISTS observer_metrics (
    observer_id    TEXT NOT NULL REFERENCES observers (pubkey) ON DELETE CASCADE,
    timestamp      TIMESTAMPTZ NOT NULL,
    noise_floor    DOUBLE PRECISION,
    tx_air_secs    BIGINT,
    rx_air_secs    BIGINT,
    recv_errors    BIGINT,
    battery_mv     BIGINT,
    packets_sent   BIGINT,
    packets_recv   BIGINT,
    PRIMARY KEY (observer_id, timestamp)
);

CREATE TABLE IF NOT EXISTS dropped_packets (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    hash           TEXT,
    raw_hex        TEXT,
    reason         TEXT NOT NULL,
    observer_id    TEXT,
    observer_name  TEXT,
    node_pubkey    TEXT,
    node_name      TEXT,
    dropped_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dropped_packets_dropped_at ON dropped_packets (dropped_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS client_rx_observations (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rx_pubkey      TEXT NOT NULL,
    rx_at          TIMESTAMPTZ NOT NULL,
    ingested_at    TIMESTAMPTZ NOT NULL,
    pkt_hash       TEXT NOT NULL,
    route_type     INTEGER NOT NULL,
    payload_type   INTEGER NOT NULL,
    code1          TEXT,
    code2          TEXT,
    scope_name     TEXT,
    hash_size      INTEGER NOT NULL,
    hop_count      INTEGER NOT NULL,
    path_json      TEXT,
    forwarder      TEXT,
    snr            DOUBLE PRECISION,
    rssi           INTEGER,
    lat            DOUBLE PRECISION NOT NULL,
    lon            DOUBLE PRECISION NOT NULL,
    pos_acc_m      DOUBLE PRECISION,
    UNIQUE (rx_pubkey, pkt_hash, rx_at)
);

-- The regions a repeater says it forwards, as answered by the repeater itself.
-- Two sources: 'client' is an answer a mobile companion relayed (every answer is
-- a row, so the table keeps the history), and 'neighbors_report' is what an
-- observer's /neighbors report said (one row per target and observer, kept up
-- to date in place). regions holds the names as sent: '*' is the flood wildcard,
-- and an empty array is a deliberate answer ("nothing flood-allowed"). A
-- repeater that did not answer has no row.
CREATE TABLE IF NOT EXISTS node_declared_regions (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    target          TEXT NOT NULL CHECK (target <> ''),
    source          TEXT NOT NULL CONSTRAINT node_declared_regions_source CHECK (source IN ('client', 'neighbors_report')),
    rx_pubkey       TEXT NOT NULL,
    observed_at     TIMESTAMPTZ NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL,
    regions         TEXT[] NOT NULL CONSTRAINT node_declared_regions_names CHECK (array_position(regions, '') IS NULL AND array_position(regions, NULL) IS NULL),
    truncated       BOOLEAN NOT NULL DEFAULT false,
    lat             DOUBLE PRECISION,
    lon             DOUBLE PRECISION,
    pos_acc_m       DOUBLE PRECISION,
    repeater_clock  BIGINT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ndr_client_answer
    ON node_declared_regions (target, rx_pubkey, observed_at) WHERE source = 'client';
CREATE UNIQUE INDEX IF NOT EXISTS idx_ndr_report_answer
    ON node_declared_regions (target, rx_pubkey) WHERE source = 'neighbors_report';

-- The scope audit, computed by the analytics service and read by the server.
-- It compares what each repeater declared with what it was seen forwarding in a
-- window. scope_audits has one row per window and says when it was computed; its
-- child tables hold that window's result and are replaced with it, in one
-- transaction, so a reader never sees half of one run. Names and roles are not
-- stored: they are read from nodes when the audit is served.
CREATE TABLE IF NOT EXISTS scope_audits (
    lookback             TEXT PRIMARY KEY CONSTRAINT scope_audits_lookback CHECK (lookback IN ('1h', '24h', '7d')),
    computed_at          TIMESTAMPTZ NOT NULL,
    since                TIMESTAMPTZ NOT NULL,
    -- More unnameable packets existed than verification looked at.
    verification_truncated BOOLEAN NOT NULL,
    -- Verification could not run, so no region was corroborated.
    verification_failed    BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS scope_audit_repeaters (
    lookback             TEXT NOT NULL REFERENCES scope_audits(lookback) ON DELETE CASCADE,
    target               TEXT NOT NULL CHECK (target <> ''),
    declared_at          TIMESTAMPTZ NOT NULL,
    -- The declared list as sent: '*' is the wildcard, names may carry a '#'.
    regions              TEXT[] NOT NULL,
    declared_truncated   BOOLEAN NOT NULL,
    -- Declared named regions with no named or verified evidence.
    not_observed         TEXT[] NOT NULL,
    unscoped_packets     BIGINT NOT NULL CHECK (unscoped_packets >= 0),
    ambiguous_hops       BIGINT NOT NULL CHECK (ambiguous_hops >= 0),
    unmatched_packets    BIGINT NOT NULL CHECK (unmatched_packets >= 0),
    unmatched_sampled    BIGINT NOT NULL CHECK (unmatched_sampled >= 0),
    PRIMARY KEY (lookback, target)
);

-- Regions a repeater was seen forwarding by name without declaring them.
CREATE TABLE IF NOT EXISTS scope_audit_undeclared (
    lookback   TEXT NOT NULL,
    target     TEXT NOT NULL,
    scope      TEXT NOT NULL CHECK (scope <> ''),
    packets    BIGINT NOT NULL CHECK (packets > 0),
    first_seen TIMESTAMPTZ NOT NULL,
    last_seen  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (lookback, target, scope),
    FOREIGN KEY (lookback, target) REFERENCES scope_audit_repeaters(lookback, target) ON DELETE CASCADE
);

-- Per declared region this instance holds no key for, how many of the
-- repeater's own unmatched packets derive to it.
CREATE TABLE IF NOT EXISTS scope_audit_evidence (
    lookback TEXT NOT NULL,
    target   TEXT NOT NULL,
    region   TEXT NOT NULL CHECK (region <> ''),
    packets  BIGINT NOT NULL CHECK (packets > 0),
    PRIMARY KEY (lookback, target, region),
    FOREIGN KEY (lookback, target) REFERENCES scope_audit_repeaters(lookback, target) ON DELETE CASCADE
);

-- One row per polygon. A region may be disjoint (multiple rows, same iata).
-- Uploaded as one GeoJSON per region; an upload replaces all rows for that
-- iata and is rejected if the new boundary overlaps another region's.
CREATE TABLE IF NOT EXISTS iata_boundaries (
    id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    iata      TEXT NOT NULL,
    boundary  geography(POLYGON, 4326) NOT NULL
);

CREATE TABLE IF NOT EXISTS client_rf_samples (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rx_pubkey    TEXT NOT NULL,
    sampled_at   TIMESTAMPTZ NOT NULL,
    ingested_at  TIMESTAMPTZ NOT NULL,
    lat          DOUBLE PRECISION NOT NULL,
    lon          DOUBLE PRECISION NOT NULL,
    pos_acc_m    DOUBLE PRECISION,
    stationary   BOOLEAN NOT NULL DEFAULT false,
    uptime_secs  BIGINT NOT NULL,
    battery_mv   INTEGER, queue_len INTEGER, errors INTEGER,
    noise_floor  INTEGER, last_rssi INTEGER, last_snr DOUBLE PRECISION,
    tx_air_secs  BIGINT, rx_air_secs BIGINT, recv BIGINT, sent BIGINT,
    flood_rx     BIGINT, direct_rx BIGINT, flood_tx BIGINT, direct_tx BIGINT,
    recv_errors  BIGINT,
    UNIQUE (rx_pubkey, sampled_at)
);

-- The node public keys a transmission names in its decoded JSON: pubKey (the
-- advertising node), destPubKey (the addressed node) and srcPubKey (the sender).
-- Together with idx_observations_hop_nodes this is the per-node lookup. There
-- is no foreign key to nodes: a decoded key can name a node that has no row.
CREATE TABLE IF NOT EXISTS transmission_nodes (
    transmission_id  BIGINT NOT NULL REFERENCES transmissions(id) ON DELETE CASCADE,
    pubkey           TEXT NOT NULL CONSTRAINT transmission_nodes_pubkey_lowercase CHECK (pubkey = lower(pubkey) AND pubkey <> ''),
    PRIMARY KEY (pubkey, transmission_id)
);
CREATE INDEX IF NOT EXISTS idx_transmission_nodes_tx ON transmission_nodes (transmission_id);

-- Hourly rollups. Retention deletes transmissions and their observations
-- together, so what the raw rows alone could answer (lifetime totals, history
-- by hour) lives here, where no prune reaches. A day is the SUM of its 24 hours.
-- Rules for all of them: the hour is the UTC hour of the transmission's
-- first_seen (the column the prune uses), a bucket cannot be rebuilt once its
-- raw rows are gone, and nothing references them, so history outlives the rows
-- it describes. Every hour before rollup_state.rolled_through is final; later
-- hours are recomputed.
CREATE TABLE IF NOT EXISTS packet_stats_hourly (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    hour           TIMESTAMPTZ NOT NULL CONSTRAINT packet_stats_hourly_hour_utc CHECK (hour = date_trunc('hour', hour, 'UTC')),
    payload_type   INTEGER NOT NULL,
    route_type     INTEGER NOT NULL CHECK (route_type IN (-1,0,1,2,3)),
    scope_name     TEXT,
    hash_size      SMALLINT CHECK (hash_size IN (1, 2, 3)),
    payload_version INTEGER NOT NULL,
    transmissions  BIGINT NOT NULL CHECK (transmissions >= 0),
    observations   BIGINT NOT NULL CHECK (observations >= 0),
    -- Raw frame bytes of the bucket's transmissions, one count per transmission.
    bytes          BIGINT NOT NULL CHECK (bytes >= 0)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_packet_stats_hourly_key
    ON packet_stats_hourly (hour, payload_type, route_type, scope_name, hash_size, payload_version) NULLS NOT DISTINCT;

-- snr_* and rssi_* describe only the observations that carry the measurement;
-- the sum, minimum and maximum are NULL exactly when its count is 0.
CREATE TABLE IF NOT EXISTS observer_stats_hourly (
    hour          TIMESTAMPTZ NOT NULL CONSTRAINT observer_stats_hourly_hour_utc CHECK (hour = date_trunc('hour', hour, 'UTC')),
    observer_idx  BIGINT NOT NULL,
    observations  BIGINT NOT NULL CHECK (observations >= 0),
    snr_count     BIGINT NOT NULL CHECK (snr_count >= 0),
    snr_sum       DOUBLE PRECISION,
    snr_min       DOUBLE PRECISION,
    snr_max       DOUBLE PRECISION,
    rssi_count    BIGINT NOT NULL CHECK (rssi_count >= 0),
    rssi_sum      DOUBLE PRECISION,
    rssi_min      DOUBLE PRECISION,
    rssi_max      DOUBLE PRECISION,
    score_count   BIGINT NOT NULL DEFAULT 0 CHECK (score_count >= 0),
    score_sum     DOUBLE PRECISION,
    PRIMARY KEY (hour, observer_idx),
    CONSTRAINT observer_stats_hourly_counts CHECK (snr_count <= observations AND rssi_count <= observations AND score_count <= observations),
    CONSTRAINT observer_stats_hourly_score_shape CHECK ((score_count = 0) = (score_sum IS NULL)),
    CONSTRAINT observer_stats_hourly_snr_shape CHECK ((snr_count = 0) = (snr_sum IS NULL AND snr_min IS NULL AND snr_max IS NULL)),
    CONSTRAINT observer_stats_hourly_rssi_shape CHECK ((rssi_count = 0) = (rssi_sum IS NULL AND rssi_min IS NULL AND rssi_max IS NULL))
);

CREATE TABLE IF NOT EXISTS channel_stats_hourly (
    hour               TIMESTAMPTZ NOT NULL CONSTRAINT channel_stats_hourly_hour_utc CHECK (hour = date_trunc('hour', hour, 'UTC')),
    channel_hash       TEXT NOT NULL,
    channel_encrypted  BOOLEAN NOT NULL,
    messages           BIGINT NOT NULL CHECK (messages >= 0),
    PRIMARY KEY (hour, channel_hash, channel_encrypted)
);

CREATE TABLE IF NOT EXISTS rollup_state (
    name            TEXT PRIMARY KEY CHECK (name <> ''),
    rolled_through  TIMESTAMPTZ NOT NULL CONSTRAINT rollup_state_hour_utc CHECK (rolled_through = date_trunc('hour', rolled_through, 'UTC')),
    updated_at      TIMESTAMPTZ NOT NULL
);

-- More dimensions that cannot be rebuilt once the raw rows are pruned. The job
-- recomputes the trailing window of each; day tables use the UTC day of the
-- transmission's first_seen and recompute whole days, so the watermark they
-- follow is always a UTC midnight. No foreign keys: history outlives the rows.

-- Observations by path length, per message type. A TRACE can carry more hops than
-- the 64 of a packet's header path: the production snapshot has TRACE
-- observations with 68 to 154. The bound is therefore only what fits in a byte.
CREATE TABLE IF NOT EXISTS hop_stats_hourly (
    hour          TIMESTAMPTZ NOT NULL CONSTRAINT hop_stats_hourly_hour_utc CHECK (hour = date_trunc('hour', hour, 'UTC')),
    payload_type  INTEGER NOT NULL,
    hop_count     SMALLINT NOT NULL CHECK (hop_count BETWEEN 0 AND 255),
    observations  BIGINT NOT NULL CHECK (observations > 0),
    -- Observation time minus the transmission's first_seen, in milliseconds,
    -- floored at 0 (an observer clock behind the first hearing would be negative).
    delay_sum_ms  BIGINT NOT NULL CHECK (delay_sum_ms >= 0),
    delay_max_ms  BIGINT NOT NULL CHECK (delay_max_ms >= 0),
    PRIMARY KEY (hour, payload_type, hop_count)
);

-- Which observers hear which message types, under which scope.
CREATE TABLE IF NOT EXISTS observer_type_stats_daily (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    day           DATE NOT NULL,
    observer_idx  BIGINT NOT NULL,
    payload_type  INTEGER NOT NULL,
    scope_name    TEXT,
    direction     TEXT,
    observations  BIGINT NOT NULL CHECK (observations > 0),
    snr_count     BIGINT NOT NULL CHECK (snr_count >= 0),
    snr_sum       DOUBLE PRECISION,
    snr_min       DOUBLE PRECISION,
    snr_max       DOUBLE PRECISION,
    rssi_count    BIGINT NOT NULL CHECK (rssi_count >= 0),
    rssi_sum      DOUBLE PRECISION,
    rssi_min      DOUBLE PRECISION,
    rssi_max      DOUBLE PRECISION,
    CONSTRAINT observer_type_stats_daily_counts CHECK (snr_count <= observations AND rssi_count <= observations),
    CONSTRAINT observer_type_stats_daily_snr_shape CHECK ((snr_count = 0) = (snr_sum IS NULL AND snr_min IS NULL AND snr_max IS NULL)),
    CONSTRAINT observer_type_stats_daily_rssi_shape CHECK ((rssi_count = 0) = (rssi_sum IS NULL AND rssi_min IS NULL AND rssi_max IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_observer_type_stats_daily_key
    ON observer_type_stats_daily (day, observer_idx, payload_type, scope_name, direction) NULLS NOT DISTINCT;

-- Transmissions by originating node. from_pubkey is set only for payloads that
-- carry a full key (ADVERT and similar), so this is advert-centric.
CREATE TABLE IF NOT EXISTS node_stats_daily (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    day            DATE NOT NULL,
    node_pubkey    TEXT NOT NULL,
    payload_type   INTEGER NOT NULL,
    scope_name     TEXT,
    transmissions  BIGINT NOT NULL CHECK (transmissions > 0),
    observations   BIGINT NOT NULL CHECK (observations >= 0),
    snr_count     BIGINT NOT NULL CHECK (snr_count >= 0),
    snr_sum       DOUBLE PRECISION,
    snr_min       DOUBLE PRECISION,
    snr_max       DOUBLE PRECISION,
    rssi_count    BIGINT NOT NULL CHECK (rssi_count >= 0),
    rssi_sum      DOUBLE PRECISION,
    rssi_min      DOUBLE PRECISION,
    rssi_max      DOUBLE PRECISION,
    -- The node's own clock against our receive time, for ADVERTs: seconds of
    -- first_seen minus the advert timestamp. clock_off_count counts adverts more
    -- than an hour out either way.
    clock_count        BIGINT NOT NULL DEFAULT 0 CHECK (clock_count >= 0),
    clock_off_count    BIGINT NOT NULL DEFAULT 0 CHECK (clock_off_count >= 0),
    clock_skew_sum_s   BIGINT,
    clock_skew_min_s   BIGINT,
    clock_skew_max_s   BIGINT,
    -- ADVERTs whose signature did not verify.
    invalid_signatures BIGINT NOT NULL DEFAULT 0 CHECK (invalid_signatures >= 0),
    CONSTRAINT node_stats_daily_counts CHECK (snr_count <= observations AND rssi_count <= observations AND clock_off_count <= clock_count AND invalid_signatures <= transmissions),
    CONSTRAINT node_stats_daily_snr_shape CHECK ((snr_count = 0) = (snr_sum IS NULL AND snr_min IS NULL AND snr_max IS NULL)),
    CONSTRAINT node_stats_daily_rssi_shape CHECK ((rssi_count = 0) = (rssi_sum IS NULL AND rssi_min IS NULL AND rssi_max IS NULL)),
    CONSTRAINT node_stats_daily_clock_shape CHECK ((clock_count = 0) = (clock_skew_sum_s IS NULL AND clock_skew_min_s IS NULL AND clock_skew_max_s IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_node_stats_daily_key
    ON node_stats_daily (day, node_pubkey, payload_type, scope_name) NULLS NOT DISTINCT;

-- Which advertising nodes each observer heard each day.
CREATE TABLE IF NOT EXISTS observer_heard_daily (
    day           DATE NOT NULL,
    observer_idx  BIGINT NOT NULL,
    node_pubkey   TEXT NOT NULL,
    adverts       BIGINT NOT NULL CHECK (adverts > 0),
    PRIMARY KEY (day, observer_idx, node_pubkey)
);

-- Observations that passed through a relay (a resolved hop; hop_nodes 0 is
-- unresolved and is not counted), by message type and scope.
CREATE TABLE IF NOT EXISTS relay_stats_daily (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    day           DATE NOT NULL,
    node_pubkey   TEXT NOT NULL,
    payload_type  INTEGER NOT NULL,
    scope_name    TEXT,
    observations  BIGINT NOT NULL CHECK (observations > 0)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_relay_stats_daily_key
    ON relay_stats_daily (day, node_pubkey, payload_type, scope_name) NULLS NOT DISTINCT;

-- Transport transmissions by scope code, including codes that matched no
-- configured region (scope_name ''), so a new region in use is noticed.
CREATE TABLE IF NOT EXISTS scope_code_stats_hourly (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    hour           TIMESTAMPTZ NOT NULL CONSTRAINT scope_code_stats_hourly_hour_utc CHECK (hour = date_trunc('hour', hour, 'UTC')),
    route_type     INTEGER NOT NULL CHECK (route_type IN (0, 3)),
    code1          TEXT,
    code2          TEXT,
    scope_name     TEXT,
    transmissions  BIGINT NOT NULL CHECK (transmissions > 0),
    observations   BIGINT NOT NULL CHECK (observations >= 0)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_scope_code_stats_hourly_key
    ON scope_code_stats_hourly (hour, route_type, code1, code2, scope_name) NULLS NOT DISTINCT;

-- How the transport codes of each day's new transmissions were decided, counted
-- from transmissions.scope_match.
CREATE TABLE IF NOT EXISTS scope_match_daily (
    day                    DATE PRIMARY KEY,
    unique_matches         BIGINT NOT NULL CHECK (unique_matches >= 0),
    explicit_over_derived  BIGINT NOT NULL CHECK (explicit_over_derived >= 0),
    ambiguous              BIGINT NOT NULL CHECK (ambiguous >= 0),
    none_matches           BIGINT NOT NULL CHECK (none_matches >= 0)
);

-- How far traces get: one row per day, hash size, route length and number of
-- hops completed (the SNR bytes that came back), counting each trace once.
CREATE TABLE IF NOT EXISTS trace_stats_daily (
    day              DATE NOT NULL,
    hash_bytes       SMALLINT NOT NULL CHECK (hash_bytes IN (1, 2, 4, 8)),
    route_hops       INTEGER NOT NULL CHECK (route_hops > 0),
    hops_completed   INTEGER NOT NULL CHECK (hops_completed >= 0),
    traces           BIGINT NOT NULL CHECK (traces > 0),
    CONSTRAINT trace_stats_daily_completed CHECK (hops_completed <= route_hops),
    PRIMARY KEY (day, hash_bytes, route_hops, hops_completed)
);

-- Neighbor links: one row per day for each directed link that packets showed,
-- sender transmitted and receiver heard it. Five kinds, by where the link sits on
-- the path (the originator sent the packet, the observer reported hearing it, and
-- path hops are the relays between them in the order they forwarded it):
--   zero_hop   originator to observer, nothing in between: an ADVERT on any route
--              with an empty path (zero-hop adverts are sent direct), or an
--              ANON_REQ on a flood route with an empty path;
--   first_hop  originator to the first relay on the path;
--   mid_hop    one relay to the next, for every pair of neighbors on the path;
--   last_hop   the last relay on the path to the observer;
--   trace_hop  the previous node on a TRACE route to the next, from the SNR the
--              next node measured and appended; the first route hop has no
--              sender (the originator is not in the packet), so it has no row.
-- Path kinds count flood routes only (0 and 1), because on a direct route the
-- path is the route still to go. The observer's own transmissions never count.
-- zero_hop and first_hop need a full originator key, so only ADVERT and ANON_REQ
-- have them. TRACE is left out of the other kinds: its path bytes are SNR values.
-- An end that came as a full key (the originator, the observer) is stored whole
-- with no prefix. An end that came as a hop is stored as sent in *_prefix, and the
-- full key beside it when exactly one repeater or room starts with the prefix (not
-- counting the other end, or the other end's key when that is known). Otherwise the
-- key is NULL and *_candidates lists every repeater or room that starts with the
-- prefix, so a reader can disambiguate later; it is empty when none match. Both
-- ends of a mid_hop or trace_hop can be unresolved, each with its own candidates: the
-- pair still says that one of these nodes hears one of those. A link that names no
-- one on either end is not stored. Rows are never rewritten after the day is rolled.
-- transmissions counts distinct packets and observations counts the copies
-- observers reported, so a packet heard by ten observers is 1 and 10; a trace counts
-- once for each link it measured. observers lists, sorted, the observers that reported
-- the link that day, by key: for zero_hop and last_hop only the receiver, for first_hop
-- and mid_hop the observers whose copies carried the path, and none for trace_hop,
-- which no observer reported. SNR and RSSI are the receiver's reception:
-- zero_hop and last_hop have both (the observer is the receiver), trace_hop has SNR
-- only, first_hop and mid_hop have neither.
CREATE TABLE IF NOT EXISTS neighbor_links_daily (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    day              DATE NOT NULL,
    kind             TEXT NOT NULL CONSTRAINT neighbor_links_daily_kind CHECK (kind IN ('zero_hop', 'first_hop', 'mid_hop', 'last_hop', 'trace_hop')),
    sender           TEXT CONSTRAINT neighbor_links_daily_sender CHECK (sender ~ '^[0-9a-f]{64}$'),
    receiver         TEXT CONSTRAINT neighbor_links_daily_receiver CHECK (receiver ~ '^[0-9a-f]{64}$'),
    sender_prefix    TEXT CONSTRAINT neighbor_links_daily_sender_prefix CHECK (sender_prefix ~ '^([0-9a-f]{2}){1,32}$'),
    receiver_prefix  TEXT CONSTRAINT neighbor_links_daily_receiver_prefix CHECK (receiver_prefix ~ '^([0-9a-f]{2}){1,32}$'),
    sender_candidates   TEXT[] NOT NULL DEFAULT '{}',
    receiver_candidates TEXT[] NOT NULL DEFAULT '{}',
    transmissions    BIGINT NOT NULL CHECK (transmissions > 0),
    observations     BIGINT NOT NULL CHECK (observations > 0),
    snr_count        BIGINT NOT NULL CHECK (snr_count >= 0),
    snr_sum          DOUBLE PRECISION,
    snr_min          DOUBLE PRECISION,
    snr_max          DOUBLE PRECISION,
    rssi_count       BIGINT NOT NULL CHECK (rssi_count >= 0),
    rssi_sum         DOUBLE PRECISION,
    rssi_min         DOUBLE PRECISION,
    rssi_max         DOUBLE PRECISION,
    first_seen       TIMESTAMPTZ NOT NULL,
    last_seen        TIMESTAMPTZ NOT NULL,
    observers        TEXT[] NOT NULL DEFAULT '{}',
    CONSTRAINT neighbor_links_daily_ends_by_kind CHECK (CASE kind
        WHEN 'zero_hop'  THEN sender IS NOT NULL AND receiver IS NOT NULL AND sender_prefix IS NULL AND receiver_prefix IS NULL
        WHEN 'first_hop' THEN sender IS NOT NULL AND sender_prefix IS NULL AND receiver_prefix IS NOT NULL
        WHEN 'last_hop'  THEN receiver IS NOT NULL AND receiver_prefix IS NULL AND sender_prefix IS NOT NULL
        ELSE sender_prefix IS NOT NULL AND receiver_prefix IS NOT NULL
    END),
    CONSTRAINT neighbor_links_daily_informative CHECK (sender IS NOT NULL OR receiver IS NOT NULL
        OR cardinality(sender_candidates) > 0 OR cardinality(receiver_candidates) > 0),
    CONSTRAINT neighbor_links_daily_distinct_ends CHECK (sender IS NULL OR receiver IS NULL OR sender <> receiver),
    CONSTRAINT neighbor_links_daily_sender_matches_prefix CHECK (starts_with(sender, sender_prefix) IS NOT FALSE),
    CONSTRAINT neighbor_links_daily_receiver_matches_prefix CHECK (starts_with(receiver, receiver_prefix) IS NOT FALSE),
    CONSTRAINT neighbor_links_daily_prefix_sizes CHECK (length(sender_prefix) = length(receiver_prefix)),
    CONSTRAINT neighbor_links_daily_sender_candidates_open CHECK (sender IS NULL OR sender_candidates = '{}'),
    CONSTRAINT neighbor_links_daily_receiver_candidates_open CHECK (receiver IS NULL OR receiver_candidates = '{}'),
    CONSTRAINT neighbor_links_daily_candidates_ambiguous CHECK (cardinality(sender_candidates) <> 1 AND cardinality(receiver_candidates) <> 1),
    CONSTRAINT neighbor_links_daily_candidates_not_null CHECK (array_position(sender_candidates, NULL) IS NULL AND array_position(receiver_candidates, NULL) IS NULL),
    CONSTRAINT neighbor_links_daily_candidates_exclude_ends CHECK (COALESCE(NOT (receiver = ANY (sender_candidates)), true) AND COALESCE(NOT (sender = ANY (receiver_candidates)), true)),
    CONSTRAINT neighbor_links_daily_counts CHECK (transmissions <= observations AND snr_count <= observations AND rssi_count <= observations),
    CONSTRAINT neighbor_links_daily_signal_kind CHECK (kind IN ('zero_hop', 'last_hop', 'trace_hop') OR (snr_count = 0 AND rssi_count = 0)),
    CONSTRAINT neighbor_links_daily_trace_signal CHECK (kind <> 'trace_hop' OR rssi_count = 0),
    CONSTRAINT neighbor_links_daily_snr_shape CHECK ((snr_count = 0) = (snr_sum IS NULL AND snr_min IS NULL AND snr_max IS NULL)),
    CONSTRAINT neighbor_links_daily_rssi_shape CHECK ((rssi_count = 0) = (rssi_sum IS NULL AND rssi_min IS NULL AND rssi_max IS NULL)),
    CONSTRAINT neighbor_links_daily_seen CHECK (first_seen <= last_seen),
    CONSTRAINT neighbor_links_daily_observers_keys CHECK (array_position(observers, NULL) IS NULL AND array_to_string(observers, '') ~ '^([0-9a-f]{64})*$'),
    CONSTRAINT neighbor_links_daily_observers_count CHECK (cardinality(observers) <= observations),
    CONSTRAINT neighbor_links_daily_observers_trace CHECK (kind <> 'trace_hop' OR observers = '{}'),
    CONSTRAINT neighbor_links_daily_observers_receiver CHECK (kind NOT IN ('zero_hop', 'last_hop') OR observers = ARRAY[receiver])
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_neighbor_links_daily_key
    ON neighbor_links_daily (day, kind, sender, receiver, sender_prefix, receiver_prefix) NULLS NOT DISTINCT;
CREATE INDEX IF NOT EXISTS idx_neighbor_links_daily_sender ON neighbor_links_daily (sender, day) WHERE sender IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_neighbor_links_daily_receiver ON neighbor_links_daily (receiver, day) WHERE receiver IS NOT NULL;

-- Who talks to whom: transmissions per day, payload type, sender and destination.
-- REQ, RESPONSE, TXT_MSG and PATH name both ends by their 1-byte hash, which
-- several nodes can share, so the hash is stored as sent. ANON_REQ names its
-- destination by hash and, when it is not using a one-time key, its sender by full
-- key. Each transmission counts once.
CREATE TABLE IF NOT EXISTS node_pair_stats_daily (
    day           DATE NOT NULL,
    payload_type  INTEGER NOT NULL,
    src_hash      TEXT CONSTRAINT node_pair_stats_daily_src_hash CHECK (src_hash ~ '^[0-9a-f]{2}$'),
    src_pubkey    TEXT CONSTRAINT node_pair_stats_daily_src_pubkey CHECK (src_pubkey ~ '^[0-9a-f]{64}$'),
    dest_hash     TEXT NOT NULL CONSTRAINT node_pair_stats_daily_dest_hash CHECK (dest_hash ~ '^[0-9a-f]{2}$'),
    transmissions BIGINT NOT NULL CHECK (transmissions > 0),
    CONSTRAINT node_pair_stats_daily_one_source CHECK ((src_hash IS NULL) <> (src_pubkey IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_node_pair_stats_daily_key
    ON node_pair_stats_daily (day, payload_type, src_hash, src_pubkey, dest_hash) NULLS NOT DISTINCT;

-- Who spoke on each channel each day, for the messages that were decrypted. Names
-- and counts only; the text is not kept.
CREATE TABLE IF NOT EXISTS channel_senders_daily (
    day           DATE NOT NULL,
    channel_hash  TEXT NOT NULL CONSTRAINT channel_senders_daily_channel_hash CHECK (channel_hash ~ '^[0-9A-F]{2}$'),
    sender        TEXT NOT NULL CONSTRAINT channel_senders_daily_sender CHECK (sender <> ''),
    messages      BIGINT NOT NULL CHECK (messages > 0),
    PRIMARY KEY (day, channel_hash, sender)
);

-- ACK packets by length and attempt number. payload_type is ACK (3) or MULTIPART
-- (10), whose inner packet is an ACK. A packet that does not carry the field has
-- NULL for it.
CREATE TABLE IF NOT EXISTS ack_stats_daily (
    day           DATE NOT NULL,
    payload_type  INTEGER NOT NULL CONSTRAINT ack_stats_daily_payload_type CHECK (payload_type IN (3, 10)),
    ack_len       INTEGER CONSTRAINT ack_stats_daily_ack_len CHECK (ack_len >= 0),
    attempt       INTEGER CONSTRAINT ack_stats_daily_attempt CHECK (attempt >= 0),
    acks          BIGINT NOT NULL CHECK (acks > 0)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ack_stats_daily_key
    ON ack_stats_daily (day, payload_type, ack_len, attempt) NULLS NOT DISTINCT;

-- Packets the decoder could not read, by payload type and the decoder's error
-- (cut to 200 characters).
CREATE TABLE IF NOT EXISTS decode_errors_daily (
    day           DATE NOT NULL,
    payload_type  INTEGER NOT NULL,
    error         TEXT NOT NULL CONSTRAINT decode_errors_daily_error CHECK (error <> '' AND length(error) <= 200),
    packets       BIGINT NOT NULL CHECK (packets > 0),
    PRIMARY KEY (day, payload_type, error)
);

-- A log of nodes that were deleted (the geofilter prune is the only caller),
-- written by the delete itself. Deleting a node cascades away its history, so
-- this keeps who it was and when it was added and removed. A node deleted and
-- later added again has one row per removal.
CREATE TABLE IF NOT EXISTS removed_nodes (
    public_key    TEXT NOT NULL,
    removed_at    TIMESTAMPTZ NOT NULL,
    name          TEXT,
    role          TEXT,
    lat           DOUBLE PRECISION,
    lon           DOUBLE PRECISION,
    first_seen    TIMESTAMPTZ NOT NULL,
    last_seen     TIMESTAMPTZ NOT NULL,
    advert_count  INTEGER NOT NULL,
    PRIMARY KEY (public_key, removed_at)
);

-- Nodes added and removed per UTC day and role. Added counts each node's
-- first_seen day, from the nodes table and the removed_nodes log, so a node
-- added and removed later still counts as added; removed counts removed_at. A
-- day with neither has no row. Rebuilt from those two tables on every rollup, so
-- it covers every day back to the oldest first_seen. The growth curve is the
-- running sum of added minus removed.
CREATE TABLE IF NOT EXISTS node_changes_daily (
    day      DATE NOT NULL,
    role     TEXT NOT NULL,
    added    INTEGER NOT NULL CHECK (added >= 0),
    removed  INTEGER NOT NULL CHECK (removed >= 0),
    CONSTRAINT node_changes_daily_changed CHECK (added + removed > 0),
    PRIMARY KEY (day, role)
);

-- What each ADVERT said a node was: its name, position and telemetry. One row is
-- the full state of one advert, so a column is NULL only when that advert did not
-- carry it (a repeater advert has no battery; an advert without a fix has no
-- position). A row is written at ingest, when the advert's transmission is new
-- and the node reported telemetry, or its name changed (ignoring case), or it
-- moved more than 25 m from its last history row (or from the nodes row when
-- it has no history). reported_at is the transmission's first_seen. There is no
-- foreign key to transmissions: history outlives the pruned packets. (0, 0)
-- means no fix and is stored as no position. The history goes when the node is
-- deleted. Kept forever; partition by month only if it passes about 20M rows a year.
CREATE TABLE IF NOT EXISTS node_history (
    node_pubkey    TEXT NOT NULL REFERENCES nodes(public_key) ON DELETE CASCADE,
    reported_at    TIMESTAMPTZ NOT NULL,
    name           TEXT CONSTRAINT node_history_name_not_empty CHECK (name <> ''),
    lat            DOUBLE PRECISION CONSTRAINT node_history_lat_range CHECK (lat BETWEEN -90 AND 90),
    lon            DOUBLE PRECISION CONSTRAINT node_history_lon_range CHECK (lon BETWEEN -180 AND 180),
    battery_mv     INTEGER CONSTRAINT node_history_battery_mv_range CHECK (battery_mv >= 0),
    temperature_c  DOUBLE PRECISION,
    PRIMARY KEY (node_pubkey, reported_at),
    CONSTRAINT node_history_position_pair CHECK ((lat IS NULL) = (lon IS NULL)),
    CONSTRAINT node_history_not_blank CHECK (name IS NOT NULL OR lat IS NOT NULL OR battery_mv IS NOT NULL OR temperature_c IS NOT NULL)
);
-- The latest value of each telemetry column, newest first, for the view below.
CREATE INDEX IF NOT EXISTS idx_node_history_battery
    ON node_history (node_pubkey, reported_at DESC) WHERE battery_mv IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_node_history_temperature
    ON node_history (node_pubkey, reported_at DESC) WHERE temperature_c IS NOT NULL;

-- A node with its latest telemetry and the regions an observer's neighbors
-- report last said it forwards (configured_scope, comma-separated, and when).
-- Each telemetry column is the newest non-NULL value in node_history, so a
-- battery-only advert does not blank the last temperature.
-- The geography column is left out: readers use lat and lon.
CREATE OR REPLACE VIEW nodes_with_telemetry AS
SELECT n.id, n.public_key, n.name, n.role, n.lat, n.lon, n.last_seen, n.first_seen,
       n.advert_count, n.foreign_advert, n.default_scope, n.multibyte_sup,
       n.multibyte_evidence,
       array_to_string(d.regions, ',') AS configured_scope,
       d.observed_at AS configured_scope_at,
       (SELECT h.battery_mv FROM node_history h
         WHERE h.node_pubkey = n.public_key AND h.battery_mv IS NOT NULL
         ORDER BY h.reported_at DESC LIMIT 1) AS battery_mv,
       (SELECT h.temperature_c FROM node_history h
         WHERE h.node_pubkey = n.public_key AND h.temperature_c IS NOT NULL
         ORDER BY h.reported_at DESC LIMIT 1) AS temperature_c
FROM nodes n
LEFT JOIN LATERAL (
    SELECT r.regions, r.observed_at FROM node_declared_regions r
    WHERE r.target = n.public_key AND r.source = 'neighbors_report'
    ORDER BY r.observed_at DESC LIMIT 1
) d ON true;

-- CONTROL discovery traffic by day. A DISCOVER_RESP names its responder and its
-- node type and carries the SNR at which the responder heard the request; a
-- DISCOVER_REQ names no node.
CREATE TABLE IF NOT EXISTS discovery_stats_daily (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    day            DATE NOT NULL,
    subtype        TEXT NOT NULL,
    node_pubkey    TEXT,
    node_type      INTEGER,
    transmissions  BIGINT NOT NULL CHECK (transmissions > 0),
    observations   BIGINT NOT NULL CHECK (observations >= 0),
    -- A DISCOVER_RESP carries the SNR the responder measured on the request, as
    -- a signed byte holding SNR * 4 (quarter dB). These columns keep that
    -- integer; divide by 4 for dB.
    ctrl_snr_x4_count BIGINT NOT NULL CHECK (ctrl_snr_x4_count >= 0),
    ctrl_snr_x4_sum   BIGINT,
    ctrl_snr_x4_min   INTEGER,
    ctrl_snr_x4_max   INTEGER,
    CONSTRAINT discovery_stats_daily_shape CHECK ((ctrl_snr_x4_count = 0) = (ctrl_snr_x4_sum IS NULL AND ctrl_snr_x4_min IS NULL AND ctrl_snr_x4_max IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_discovery_stats_daily_key
    ON discovery_stats_daily (day, subtype, node_pubkey, node_type) NULLS NOT DISTINCT;

-- One row per discovery scan and UTC day. A scan is a DISCOVER_REQ and the
-- DISCOVER_RESPs that echo its 32-bit tag. A REQ can be unheard (requests 0)
-- when only responses reached an observer, and a REQ can go unanswered
-- (responses 0). A response that lands after midnight gets its own row on the
-- next day. The REQ names no sender: requester_observer_idx is set only when
-- exactly one observer reported the REQ as its own transmission.
CREATE TABLE IF NOT EXISTS discovery_scans_daily (
    id                     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    day                    DATE NOT NULL,
    tag                    BIGINT NOT NULL CHECK (tag BETWEEN 0 AND 4294967295),
    requests               BIGINT NOT NULL CHECK (requests >= 0),
    observers_heard        INTEGER NOT NULL CHECK (observers_heard >= 0),
    -- Bitmask of node types asked for, one bit per advert type; NULL when the
    -- REQ was missing or truncated, or the requests disagreed.
    filter                 INTEGER,
    -- Flags bit 0: responders send an 8-byte key prefix instead of the key.
    prefix_only            BOOLEAN,
    since                  BIGINT,
    requester_observer_idx BIGINT,
    responses              BIGINT NOT NULL CHECK (responses >= 0),
    CONSTRAINT discovery_scans_daily_seen CHECK (requests + responses > 0),
    CONSTRAINT discovery_scans_daily_request_fields CHECK (requests > 0 OR (filter IS NULL AND prefix_only IS NULL AND since IS NULL AND requester_observer_idx IS NULL AND observers_heard = 0))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_discovery_scans_daily_key
    ON discovery_scans_daily (day, tag);

-- Who answered which scan: one row per scan, responder and reported node type.
-- node_pubkey is the full key, or the 8-byte prefix as sent (16 hex characters)
-- when no single node matches it; NULL when the response carried no key.
CREATE TABLE IF NOT EXISTS discovery_responders_daily (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    day            DATE NOT NULL,
    tag            BIGINT NOT NULL CHECK (tag BETWEEN 0 AND 4294967295),
    node_pubkey    TEXT,
    node_type      INTEGER,
    responses      BIGINT NOT NULL CHECK (responses > 0),
    snr_x4_count   BIGINT NOT NULL CHECK (snr_x4_count >= 0),
    snr_x4_sum     BIGINT,
    snr_x4_min     INTEGER,
    snr_x4_max     INTEGER,
    CONSTRAINT discovery_responders_daily_counts CHECK (snr_x4_count <= responses),
    CONSTRAINT discovery_responders_daily_snr_shape CHECK ((snr_x4_count = 0) = (snr_x4_sum IS NULL AND snr_x4_min IS NULL AND snr_x4_max IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_discovery_responders_daily_key
    ON discovery_responders_daily (day, tag, node_pubkey, node_type) NULLS NOT DISTINCT;

-- The channel behind each one-byte channel hash. A decrypted GRP_TXT or
-- GRP_DATA names its channel, and transmissions.channel_hash then holds the
-- name, so this is the only place the hash and the name stay together after the
-- raw rows are pruned. Several names can share a hash (a one-byte hash collides).
CREATE TABLE IF NOT EXISTS channels (
    hash_hex    TEXT NOT NULL CHECK (hash_hex = upper(hash_hex) AND hash_hex <> ''),
    name        TEXT NOT NULL CHECK (name <> ''),
    first_seen  TIMESTAMPTZ NOT NULL,
    last_seen   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (hash_hex, name),
    CHECK (last_seen >= first_seen)
);

-- Observer metrics by hour. Gauges keep count, sum, min and max; counters are
-- cumulative and reset on reboot, so they keep the first and last value of the
-- hour (a reset shows as last < first).
CREATE TABLE IF NOT EXISTS observer_metrics_hourly (
    hour               TIMESTAMPTZ NOT NULL CONSTRAINT observer_metrics_hourly_hour_utc CHECK (hour = date_trunc('hour', hour, 'UTC')),
    observer_id        TEXT NOT NULL,
    samples            INTEGER NOT NULL CHECK (samples > 0),
    noise_floor_count  INTEGER NOT NULL CHECK (noise_floor_count >= 0),
    noise_floor_sum    DOUBLE PRECISION,
    noise_floor_min    DOUBLE PRECISION,
    noise_floor_max    DOUBLE PRECISION,
    battery_mv_count   INTEGER NOT NULL CHECK (battery_mv_count >= 0),
    battery_mv_sum     BIGINT,
    battery_mv_min     BIGINT,
    battery_mv_max     BIGINT,
    tx_air_first       BIGINT,
    tx_air_last        BIGINT,
    rx_air_first       BIGINT,
    rx_air_last        BIGINT,
    recv_errors_first  BIGINT,
    recv_errors_last   BIGINT,
    packets_sent_first BIGINT,
    packets_sent_last  BIGINT,
    packets_recv_first BIGINT,
    packets_recv_last  BIGINT,
    PRIMARY KEY (hour, observer_id),
    CONSTRAINT observer_metrics_hourly_noise_shape CHECK ((noise_floor_count = 0) = (noise_floor_sum IS NULL AND noise_floor_min IS NULL AND noise_floor_max IS NULL)),
    CONSTRAINT observer_metrics_hourly_battery_shape CHECK ((battery_mv_count = 0) = (battery_mv_sum IS NULL AND battery_mv_min IS NULL AND battery_mv_max IS NULL)),
    CONSTRAINT observer_metrics_hourly_pairs CHECK (
        (tx_air_first IS NULL) = (tx_air_last IS NULL) AND (rx_air_first IS NULL) = (rx_air_last IS NULL)
        AND (recv_errors_first IS NULL) = (recv_errors_last IS NULL)
        AND (packets_sent_first IS NULL) = (packets_sent_last IS NULL)
        AND (packets_recv_first IS NULL) = (packets_recv_last IS NULL))
);

-- The state of the network, one snapshot a day. "Active" means heard within
-- active_window_secs of the snapshot. The nodes table keeps only the latest
-- state, so a real snapshot cannot be rebuilt. For days before the first one,
-- the job derives an estimate from node_stats_daily, observer_heard_daily and
-- the node first_seen and removed_at dates, and marks it estimated: a node
-- counts as active when an ADVERT of it was heard on a day inside the window,
-- and a node's role is the role it has now. A node heard in several regions
-- counts in each, so region rows do not sum to the network total.
CREATE TABLE IF NOT EXISTS network_nodes_daily (
    day                 DATE NOT NULL,
    role                TEXT NOT NULL,
    active_nodes        INTEGER NOT NULL CHECK (active_nodes >= 0),
    all_nodes           INTEGER NOT NULL CHECK (all_nodes >= active_nodes),
    active_window_secs  INTEGER NOT NULL CHECK (active_window_secs > 0),
    estimated           BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (day, role)
);
CREATE TABLE IF NOT EXISTS network_region_nodes_daily (
    day                 DATE NOT NULL,
    iata                TEXT NOT NULL,
    role                TEXT NOT NULL,
    active_nodes        INTEGER NOT NULL CHECK (active_nodes >= 0),
    active_window_secs  INTEGER NOT NULL CHECK (active_window_secs > 0),
    estimated           BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (day, iata, role)
);

-- The regions in which a node's adverts were heard, by observer IATA. Derived by
-- the job and a one-minute tick; the filter on the node list reads it, so a node
-- stays in its region after its adverts are pruned.
CREATE TABLE IF NOT EXISTS node_regions (
    node_pubkey  TEXT NOT NULL REFERENCES nodes(public_key) ON DELETE CASCADE,
    iata         TEXT NOT NULL,
    first_seen   TIMESTAMPTZ NOT NULL,
    last_seen    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (node_pubkey, iata),
    CHECK (last_seen >= first_seen)
);
CREATE INDEX IF NOT EXISTS idx_node_regions_iata ON node_regions (iata);

-- Foreign adverts heard per hour. source 'stored' rows are rebuilt by the job
-- from the raw rows; 'dropped' rows are written by the ingestor for adverts it
-- discards (foreignAdverts.mode = drop), so the job never touches them.
CREATE TABLE IF NOT EXISTS foreign_heard_hourly (
    hour          TIMESTAMPTZ NOT NULL CONSTRAINT foreign_heard_hourly_hour_utc CHECK (hour = date_trunc('hour', hour, 'UTC')),
    node_pubkey   TEXT NOT NULL,
    observer_idx  BIGINT NOT NULL,
    source        TEXT NOT NULL CHECK (source IN ('stored', 'dropped')),
    adverts       BIGINT NOT NULL CHECK (adverts > 0),
    snr_count     BIGINT NOT NULL CHECK (snr_count >= 0),
    snr_sum       DOUBLE PRECISION,
    snr_max       DOUBLE PRECISION,
    rssi_count    BIGINT NOT NULL CHECK (rssi_count >= 0),
    rssi_sum      DOUBLE PRECISION,
    rssi_max      DOUBLE PRECISION,
    PRIMARY KEY (hour, node_pubkey, observer_idx, source),
    CONSTRAINT foreign_heard_hourly_counts CHECK (snr_count <= adverts AND rssi_count <= adverts),
    CONSTRAINT foreign_heard_hourly_snr_shape CHECK ((snr_count = 0) = (snr_sum IS NULL AND snr_max IS NULL)),
    CONSTRAINT foreign_heard_hourly_rssi_shape CHECK ((rssi_count = 0) = (rssi_sum IS NULL AND rssi_max IS NULL))
);

-- Regions loaded from GeoJSON files (the region-import-tool output). kind
-- 'home' is the area the geofilter keeps; a node outside it, plus the buffer, is
-- foreign. Nothing is foreign while no home region is loaded.
CREATE TABLE IF NOT EXISTS regions (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    key        TEXT NOT NULL UNIQUE CHECK (key <> ''),
    name       TEXT NOT NULL,
    kind       TEXT NOT NULL CHECK (kind IN ('home', 'area', 'metro', 'iata')),
    boundary   geography(MULTIPOLYGON, 4326) NOT NULL,
    source     TEXT NOT NULL,
    loaded_at  TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_regions_boundary ON regions USING GIST (boundary);
CREATE INDEX IF NOT EXISTS idx_regions_kind ON regions (kind);

CREATE INDEX IF NOT EXISTS idx_nodes_last_seen ON nodes(last_seen);
CREATE INDEX IF NOT EXISTS idx_nodes_geom ON nodes USING GIST (geom);
CREATE INDEX IF NOT EXISTS idx_observers_last_seen ON observers(last_seen);
CREATE INDEX IF NOT EXISTS idx_tx_activity ON transmissions (last_seen);
CREATE INDEX IF NOT EXISTS idx_client_recept_heard_geo ON client_receptions(heard_key, heard_keylen, lat, lon);
CREATE INDEX IF NOT EXISTS idx_client_recept_latlon ON client_receptions(lat, lon);
CREATE INDEX IF NOT EXISTS idx_client_recept_rxat ON client_receptions(rx_at);

CREATE INDEX IF NOT EXISTS idx_observer_metrics_timestamp ON observer_metrics(timestamp);
CREATE INDEX IF NOT EXISTS idx_dropped_observer ON dropped_packets(observer_id);
CREATE INDEX IF NOT EXISTS idx_dropped_node ON dropped_packets(node_pubkey);
CREATE INDEX IF NOT EXISTS idx_nodes_foreign_advert ON nodes(foreign_advert) WHERE foreign_advert = true;

CREATE INDEX IF NOT EXISTS idx_cro_prune ON client_rx_observations(rx_at);
CREATE INDEX IF NOT EXISTS idx_cro_hash ON client_rx_observations(pkt_hash, rx_at);
CREATE INDEX IF NOT EXISTS idx_cro_forwarder ON client_rx_observations(forwarder, rx_at);
CREATE INDEX IF NOT EXISTS idx_cro_scope ON client_rx_observations(scope_name, rx_at);
CREATE INDEX IF NOT EXISTS idx_ndr_target ON node_declared_regions(target, observed_at);
CREATE INDEX IF NOT EXISTS idx_ndr_prune ON node_declared_regions(observed_at) WHERE source = 'client';
CREATE INDEX IF NOT EXISTS idx_observers_iata ON observers(iata) WHERE iata IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_iata_boundaries_iata ON iata_boundaries(iata);
CREATE INDEX IF NOT EXISTS idx_iata_boundaries_boundary ON iata_boundaries USING GIST (boundary);
CREATE INDEX idx_crf_sampled_at ON client_rf_samples(sampled_at);


-- +goose Down
DROP TABLE IF EXISTS regions;
DROP TABLE IF EXISTS channels;
DROP TABLE IF EXISTS discovery_responders_daily;
DROP TABLE IF EXISTS discovery_scans_daily;
DROP TABLE IF EXISTS discovery_stats_daily;
DROP TABLE IF EXISTS neighbor_links_daily;
DROP TABLE IF EXISTS decode_errors_daily;
DROP TABLE IF EXISTS ack_stats_daily;
DROP TABLE IF EXISTS channel_senders_daily;
DROP TABLE IF EXISTS node_pair_stats_daily;
DROP TABLE IF EXISTS trace_stats_daily;
DROP TABLE IF EXISTS node_changes_daily;
DROP TABLE IF EXISTS removed_nodes;
DROP VIEW IF EXISTS nodes_with_telemetry;
DROP TABLE IF EXISTS node_history;
DROP TABLE IF EXISTS foreign_heard_hourly;
DROP TABLE IF EXISTS node_regions;
DROP TABLE IF EXISTS network_region_nodes_daily;
DROP TABLE IF EXISTS network_nodes_daily;
DROP TABLE IF EXISTS observer_metrics_hourly;
DROP TABLE IF EXISTS scope_match_daily;
DROP TABLE IF EXISTS scope_code_stats_hourly;
DROP TABLE IF EXISTS relay_stats_daily;
DROP TABLE IF EXISTS observer_heard_daily;
DROP TABLE IF EXISTS node_stats_daily;
DROP TABLE IF EXISTS observer_type_stats_daily;
DROP TABLE IF EXISTS hop_stats_hourly;
DROP TABLE IF EXISTS rollup_state;
DROP TABLE IF EXISTS channel_stats_hourly;
DROP TABLE IF EXISTS observer_stats_hourly;
DROP TABLE IF EXISTS packet_stats_hourly;
DROP TABLE IF EXISTS transmission_nodes;
DROP TABLE IF EXISTS observation_frames;
DROP TABLE IF EXISTS observations;
DROP TABLE IF EXISTS observer_metrics;
DROP TABLE IF EXISTS dropped_packets;
DROP TABLE IF EXISTS client_rx_observations;
DROP TABLE IF EXISTS client_rf_samples;
DROP TABLE IF EXISTS client_receptions;
DROP TABLE IF EXISTS client_observers;
DROP TABLE IF EXISTS scope_audit_evidence;
DROP TABLE IF EXISTS scope_audit_undeclared;
DROP TABLE IF EXISTS scope_audit_repeaters;
DROP TABLE IF EXISTS scope_audits;
DROP TABLE IF EXISTS node_declared_regions;
DROP TABLE IF EXISTS iata_boundaries;
DROP TABLE IF EXISTS transmissions;
DROP TABLE IF EXISTS scopes;
DROP FUNCTION IF EXISTS scope_key(TEXT, TEXT);
DROP TABLE IF EXISTS observers;
DROP TABLE IF EXISTS nodes;
