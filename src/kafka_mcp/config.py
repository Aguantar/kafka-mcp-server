import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_COMMAND_TIMEOUT = int(os.getenv("KAFKA_COMMAND_TIMEOUT", "10"))

# Known topic descriptions — based on actual CDC pipeline and Circuit Connect
TOPIC_DESCRIPTIONS = {
    "cdc.crypto_db.crypto_trades": "Debezium CDC events from MySQL crypto_trades (Upbit 5 markets)",
    "game-events": "Circuit Connect game events (frontend → Kafka → Flink/ClickHouse)",
    "game-events-dlq": "Circuit Connect dead letter queue for failed events",
    "circuit-connect.public.leaderboard": "Debezium CDC from Circuit Connect leaderboard table",
    "circuit-connect.public.users": "Debezium CDC from Circuit Connect users table",
    "cdc": "Debezium schema history topic",
    "_schema-history": "Debezium schema history",
    "__consumer_offsets": "Kafka internal consumer offset storage",
    "_connect-configs": "Kafka Connect configuration storage",
    "_connect-offsets": "Kafka Connect offset storage",
    "_connect-status": "Kafka Connect status storage",
}

# Known consumer group descriptions
GROUP_DESCRIPTIONS = {
    "flink-cdc-consumer": "Flink CDC pipeline job — consumes crypto_trades CDC events. NOTE: 'no active members' is NORMAL because Flink uses checkpoint-based offset management, not Kafka consumer group protocol.",
    "flink-circuit-connect": "Flink Circuit Connect job — consumes game-events. NOTE: 'no active members' is NORMAL (same reason as flink-cdc-consumer).",
    "clickhouse-circuit-connect": "ClickHouse Kafka engine — directly consumes game-events into game_events table",
    "clickhouse-dim-leaderboard": "ClickHouse Kafka engine — consumes leaderboard CDC into dim_leaderboard",
    "clickhouse-dim-users": "ClickHouse Kafka engine — consumes users CDC into dim_users",
}

# Diagnostic thresholds based on actual operational experience
# Source: 46-hour outage (2026-02-21 ~ 02-23) where lag spiked due to Flink crash
LAG_WARNING_THRESHOLD = 1000    # per-partition lag
LAG_CRITICAL_THRESHOLD = 10000  # per-partition lag — similar to the outage pattern
