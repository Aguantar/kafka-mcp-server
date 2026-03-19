"""Tool: kafka_list_topics — List all topics with metadata and descriptions."""

import json

from confluent_kafka.admin import AdminClient

from ..config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_COMMAND_TIMEOUT, TOPIC_DESCRIPTIONS


def run(include_internal: bool = False) -> str:
    """List all Kafka topics with partition count, replication factor, and descriptions."""
    admin = AdminClient({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "socket.timeout.ms": KAFKA_COMMAND_TIMEOUT * 1000,
    })

    try:
        metadata = admin.list_topics(timeout=KAFKA_COMMAND_TIMEOUT)
    except Exception as e:
        return json.dumps({"error": f"Failed to list topics: {e}"})

    topics = []
    for topic_name, topic_meta in sorted(metadata.topics.items()):
        # Skip internal topics unless requested
        if not include_internal and topic_name.startswith("_"):
            continue

        partitions = topic_meta.partitions
        rf = len(list(partitions.values())[0].replicas) if partitions else 0

        topics.append({
            "name": topic_name,
            "partition_count": len(partitions),
            "replication_factor": rf,
            "description": TOPIC_DESCRIPTIONS.get(topic_name, ""),
        })

    return json.dumps({"topics": topics, "total": len(topics)}, default=str)
