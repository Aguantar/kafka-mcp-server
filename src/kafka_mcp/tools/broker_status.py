"""Tool: kafka_broker_status — Cluster and broker health check.

Based on actual 3-broker Confluent Kafka cluster (cp-kafka:7.5.3).
Experience: Kafka Cluster ID mismatch issue (README.md issue 4) —
Docker volume recreation caused meta.properties conflict, broker failed to start.
"""

import json

from confluent_kafka.admin import AdminClient

from ..config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_COMMAND_TIMEOUT


def run() -> str:
    """Check Kafka cluster health: brokers, controller, and under-replicated partitions."""
    admin = AdminClient({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "socket.timeout.ms": KAFKA_COMMAND_TIMEOUT * 1000,
    })

    try:
        metadata = admin.list_topics(timeout=KAFKA_COMMAND_TIMEOUT)
    except Exception as e:
        return json.dumps({"error": f"Failed to connect to Kafka cluster: {e}"})

    # Broker info
    brokers = []
    for bid, bmeta in sorted(metadata.brokers.items()):
        brokers.append({
            "id": bid,
            "host": bmeta.host,
            "port": bmeta.port,
        })

    controller_id = metadata.controller_id

    # Scan all topics for under-replicated partitions
    under_replicated = []
    total_partitions = 0
    for topic_name, topic_meta in metadata.topics.items():
        for pid, pmeta in topic_meta.partitions.items():
            total_partitions += 1
            if len(pmeta.isrs) < len(pmeta.replicas):
                under_replicated.append({
                    "topic": topic_name,
                    "partition": pid,
                    "replicas": len(pmeta.replicas),
                    "isr": len(pmeta.isrs),
                })

    # Diagnosis
    diagnoses = []

    if len(brokers) < 3:
        diagnoses.append(
            f"WARNING: Only {len(brokers)} broker(s) online. "
            "Expected 3 brokers for this cluster. "
            "If a broker failed to start, check for ClusterIdMismatch — "
            "Docker volume recreation can cause meta.properties conflict. "
            "Solution: clear the broker's data volume or fix meta.properties."
        )

    if under_replicated:
        diagnoses.append(
            f"WARNING: {len(under_replicated)} under-replicated partition(s). "
            "This means some replicas are not in sync. "
            "If this persists, check broker logs for disk or network issues."
        )

    if not diagnoses:
        diagnoses.append(
            f"Healthy: {len(brokers)} brokers online, "
            f"{total_partitions} partitions, "
            f"no under-replicated partitions."
        )

    result = {
        "cluster": {
            "broker_count": len(brokers),
            "controller_id": controller_id,
            "total_partitions": total_partitions,
            "under_replicated_count": len(under_replicated),
        },
        "brokers": brokers,
        "under_replicated_partitions": under_replicated,
        "diagnosis": diagnoses,
    }

    return json.dumps(result, default=str)
