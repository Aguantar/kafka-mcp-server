"""Kafka MCP Server — DataOps-focused consumer lag diagnosis and broker monitoring."""

from mcp.server.fastmcp import FastMCP

from .tools import broker_status, consumer_lag, list_topics, topic_info

mcp = FastMCP(
    "kafka-dataops-mcp",
    instructions=(
        "DataOps-focused Kafka MCP server with consumer lag diagnosis, "
        "broker health monitoring, and topic analysis. "
        "Diagnosis logic is based on actual CDC pipeline operational experience "
        "including a 50-hour Flink crash incident and Kafka cluster recovery."
    ),
)


@mcp.tool()
def kafka_consumer_lag(group: str = "") -> str:
    """Monitor consumer group lag with operational diagnosis.

    Checks committed offsets vs log-end-offsets for each partition and generates
    diagnosis based on actual incident patterns:
    - Flink groups with "no active members" is NORMAL (checkpoint-based offset management)
    - Flink groups with no active members AND growing lag = likely Flink crash
      (matches 2026-02-21 incident: MySQL DELETE → tombstone → NPE → 50h outage)
    - Non-Flink groups with no active members = consuming application is down
    - Uneven lag distribution = possible hot partition or stuck consumer

    Args:
        group: Consumer group ID. Empty = all groups.
    """
    return consumer_lag.run(group)


@mcp.tool()
def kafka_topic_info(topic: str) -> str:
    """Get topic details: partitions, replicas, ISR, configs, and health diagnosis.

    Checks replication health:
    - ISR < min.insync.replicas = writes FAILING (critical)
    - ISR < replication.factor but >= min.insync.replicas = degraded (warning)
    - Retention policy info (size-based deletion warnings)

    Args:
        topic: Topic name to inspect
    """
    return topic_info.run(topic)


@mcp.tool()
def kafka_broker_status() -> str:
    """Check Kafka cluster health: brokers, controller, under-replicated partitions.

    Detects:
    - Missing brokers (expected 3 for this cluster)
    - ClusterIdMismatch pattern (Docker volume recreation issue)
    - Under-replicated partitions across all topics
    """
    return broker_status.run()


@mcp.tool()
def kafka_list_topics(include_internal: bool = False) -> str:
    """List all Kafka topics with partition count, replication factor, and descriptions.

    Built-in descriptions for known topics (CDC pipeline, Circuit Connect).

    Args:
        include_internal: Include internal topics starting with '_' (default: False)
    """
    return list_topics.run(include_internal)


def main():
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
