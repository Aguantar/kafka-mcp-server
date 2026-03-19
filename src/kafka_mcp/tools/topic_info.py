"""Tool: kafka_topic_info — Topic details with replication health checks.

Diagnosis based on actual experience:
- cdc.crypto_db.crypto_trades: RF=3, min.insync.replicas=2
  → if ISR < 2, writes will fail (acks=all with min.insync.replicas=2)
  → learned from docs/03-cdc-pipeline.md: "min.insync.replicas must be less than replication.factor"
- game-events: RF=1, min.insync.replicas=1
  → single point of failure, acceptable for game events
"""

import json

from confluent_kafka.admin import AdminClient

from ..config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_COMMAND_TIMEOUT, TOPIC_DESCRIPTIONS


def _diagnose_topic(topic_name: str, partitions: list[dict], config: dict) -> list[str]:
    """Generate diagnosis based on topic health."""
    diagnoses = []

    rf = config.get("replication.factor", "unknown")
    min_isr = int(config.get("min.insync.replicas", "1"))

    for p in partitions:
        isr_count = p["isr_count"]
        replica_count = p["replica_count"]

        # ISR < min.insync.replicas → writes will fail
        if isr_count < min_isr:
            diagnoses.append(
                f"CRITICAL: Partition {p['partition']} ISR count ({isr_count}) < "
                f"min.insync.replicas ({min_isr}). Writes to this partition will FAIL. "
                "Check broker logs for offline replicas."
            )

        # ISR < RF but >= min_isr → degraded but functional
        if isr_count < replica_count and isr_count >= min_isr:
            diagnoses.append(
                f"WARNING: Partition {p['partition']} ISR ({isr_count}) < "
                f"replicas ({replica_count}). Degraded replication — "
                "one more broker failure could cause write failures."
            )

    # RF=1 warning for important topics
    if str(rf) == "1" and topic_name not in ("__consumer_offsets",):
        if not topic_name.startswith("_"):
            diagnoses.append(
                f"INFO: Topic has replication factor 1 — no fault tolerance. "
                "A single broker failure will cause data unavailability."
            )

    # Check retention
    retention_bytes = config.get("retention.bytes", "-1")
    if retention_bytes != "-1":
        diagnoses.append(
            f"Retention: size-based at {int(retention_bytes) / 1024 / 1024:.0f} MiB per partition. "
            "Old messages will be deleted when this limit is reached."
        )

    if not diagnoses:
        diagnoses.append("Healthy: all partitions have full ISR.")

    return diagnoses


def run(topic: str) -> str:
    """Get detailed topic info: partitions, replicas, ISR, configs, and health diagnosis."""
    admin = AdminClient({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "socket.timeout.ms": KAFKA_COMMAND_TIMEOUT * 1000,
    })

    try:
        metadata = admin.list_topics(topic=topic, timeout=KAFKA_COMMAND_TIMEOUT)
    except Exception as e:
        return json.dumps({"error": f"Failed to get topic metadata: {e}"})

    topic_meta = metadata.topics.get(topic)
    if not topic_meta:
        return json.dumps({"error": f"Topic '{topic}' not found"})

    partitions = []
    for pid, pmeta in sorted(topic_meta.partitions.items()):
        partitions.append({
            "partition": pid,
            "leader": pmeta.leader,
            "replicas": list(pmeta.replicas),
            "isr": list(pmeta.isrs),
            "replica_count": len(pmeta.replicas),
            "isr_count": len(pmeta.isrs),
        })

    # Get topic config
    config = {}
    try:
        from confluent_kafka.admin import ConfigResource, ResourceType
        resource = ConfigResource(ResourceType.TOPIC, topic)
        configs_result = admin.describe_configs([resource])
        config_entries = configs_result[resource].result()
        for key, entry in config_entries.items():
            if key in ("min.insync.replicas", "retention.bytes", "retention.ms",
                       "segment.bytes", "replication.factor", "cleanup.policy"):
                config[key] = entry.value
    except Exception:
        pass

    diagnosis = _diagnose_topic(topic, partitions, config)

    result = {
        "topic": topic,
        "description": TOPIC_DESCRIPTIONS.get(topic, ""),
        "partition_count": len(partitions),
        "replication_factor": len(partitions[0]["replicas"]) if partitions else 0,
        "partitions": partitions,
        "config": config,
        "diagnosis": diagnosis,
    }

    return json.dumps(result, default=str)
