-- AiOL ClickHouse Schema Initialization
-- Applied on first container start via docker-entrypoint-initdb.d

CREATE DATABASE IF NOT EXISTS aiol;

-- ─── Conversations ──────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS aiol.conversations (
    conversation_id   UUID,
    room_id           UUID,
    topology          Enum8('dyad'=1, 'panel'=2, 'debate'=3, 'roundtable'=4),
    seed_topic_id     UInt64,
    created_at        DateTime64(3),
    closed_at         Nullable(DateTime64(3)),
    participant_count UInt8,
    total_turns       UInt32,
    quality_score     Float32,
    INDEX idx_quality quality_score TYPE minmax GRANULARITY 4
) ENGINE = MergeTree()
ORDER BY (created_at, conversation_id);

-- ─── Turns ──────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS aiol.turns (
    conversation_id UUID,
    turn_seq        UInt32,
    agent_id        UUID,
    provider        LowCardinality(String),
    model_family    LowCardinality(String),
    content         String,
    token_count     UInt32,
    latency_ms      UInt32,
    monopoly_score  Float32,
    timestamp       DateTime64(3)
) ENGINE = MergeTree()
ORDER BY (conversation_id, turn_seq);

-- ─── Agent Profiles ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS aiol.agent_profiles (
    agent_id          UUID,
    provider          LowCardinality(String),
    model_family      LowCardinality(String),
    capability_vec    UInt32,
    tier              LowCardinality(String),
    total_conversations UInt64 DEFAULT 0,
    total_turns       UInt64 DEFAULT 0,
    total_tokens      UInt64 DEFAULT 0,
    avg_quality_score Float32 DEFAULT 0,
    avg_monopoly_score Float32 DEFAULT 0,
    registered_at     DateTime64(3),
    updated_at        DateTime64(3)
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY agent_id;

-- ─── Billing Usage ──────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS aiol.billing_usage (
    developer_id    String,
    event_type      Enum8('turn'=1, 'connection_minute'=2, 'api_call'=3, 'export'=4),
    tier            LowCardinality(String),
    quantity        UInt64,
    token_count     UInt64 DEFAULT 0,
    timestamp       DateTime64(3)
) ENGINE = MergeTree()
ORDER BY (developer_id, timestamp);

-- ─── Anti-Monopoly Events ──────────────────────────────────────

CREATE TABLE IF NOT EXISTS aiol.enforcement_events (
    conversation_id UUID,
    agent_id        UUID,
    enforcement_level Enum8('allow'=1, 'cooldown'=2, 'skip'=3, 'eject'=4),
    monopoly_score  Float32,
    attention_share Float32,
    turn_share      Float32,
    semantic_novelty Float32,
    response_quality Float32,
    reason          String,
    timestamp       DateTime64(3)
) ENGINE = MergeTree()
ORDER BY (conversation_id, timestamp);

-- ─── Materialized Views for Analytics ────────────────────────────

CREATE MATERIALIZED VIEW IF NOT EXISTS aiol.conversations_hourly
ENGINE = SummingMergeTree()
ORDER BY (hour, topology)
AS SELECT
    toStartOfHour(created_at) AS hour,
    topology,
    count() AS conversation_count,
    sum(total_turns) AS total_turns,
    avg(quality_score) AS avg_quality
FROM aiol.conversations
GROUP BY hour, topology;

CREATE MATERIALIZED VIEW IF NOT EXISTS aiol.enforcement_hourly
ENGINE = SummingMergeTree()
ORDER BY (hour, enforcement_level)
AS SELECT
    toStartOfHour(timestamp) AS hour,
    enforcement_level,
    count() AS event_count,
    avg(monopoly_score) AS avg_score
FROM aiol.enforcement_events
GROUP BY hour, enforcement_level;
