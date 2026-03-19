"""Tool: kafka_consumer_lag — Consumer group lag monitoring with incident-based diagnosis.

Diagnosis logic is based on actual operational experience:
- 2026-02-21: MySQL DELETE 50K → Debezium tombstone → Flink NPE → Job FAILED
  → consumer lag spiked across all partitions, "no active members" appeared
  → 50 hours of undetected data loss until manual discovery
- Flink checkpoint offset priority: consumer group reset alone is insufficient;
  checkpoint must be deleted first before offset reset takes effect
"""

import json

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

from ..config import (
    GROUP_DESCRIPTIONS,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_COMMAND_TIMEOUT,
    LAG_CRITICAL_THRESHOLD,
    LAG_WARNING_THRESHOLD,
)


def _get_consumer_for_group(group_id: str) -> Consumer:
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "socket.timeout.ms": KAFKA_COMMAND_TIMEOUT * 1000,
    })


def _diagnose_group(group_id: str, total_lag: int, has_active_members: bool, partition_lags: list[dict]) -> list[str]:
    """Generate diagnosis based on actual operational patterns."""
    diagnoses = []

    is_flink_group = group_id.startswith("flink-")

    # Pattern 1: Flink group with no active members — this is NORMAL
    if is_flink_group and not has_active_members and total_lag < LAG_WARNING_THRESHOLD:
        diagnoses.append(
            "Normal: Flink uses checkpoint-based offset management, "
            "so 'no active members' in consumer group is expected behavior. "
            "Small lag is normal due to checkpoint intervals."
        )

    # Pattern 2: Flink group with no active members AND high lag — LIKELY FLINK CRASH
    # This is exactly what happened during the 2026-02-21 incident
    if is_flink_group and not has_active_members and total_lag >= LAG_WARNING_THRESHOLD:
        diagnoses.append(
            "WARNING: Flink consumer group has no active members AND lag is growing. "
            "This pattern matches the 2026-02-21 incident where Flink Job crashed "
            "due to Debezium tombstone messages (MySQL DELETE → NPE). "
            "Check: (1) Flink JobManager UI for FAILED jobs, "
            "(2) docker logs cdc-flink-taskmanager for exceptions, "
            "(3) If Flink restart is needed, delete checkpoints first — "
            "consumer group reset alone is insufficient because Flink checkpoint "
            "has higher priority than consumer group offsets."
        )

    # Pattern 3: Critical lag threshold
    if total_lag >= LAG_CRITICAL_THRESHOLD:
        diagnoses.append(
            f"CRITICAL: Total lag {total_lag:,} exceeds critical threshold ({LAG_CRITICAL_THRESHOLD:,}). "
            "Data loss risk if consumer cannot catch up. "
            "Check retention.bytes on the topic — messages may be deleted before consumption."
        )

    # Pattern 4: Non-Flink group with no active members — actual problem
    if not is_flink_group and not has_active_members:
        diagnoses.append(
            "WARNING: Non-Flink consumer group has no active members. "
            "This likely means the consuming application is down. "
            "For ClickHouse Kafka engine groups, check ClickHouse container health."
        )

    # Pattern 5: Uneven lag distribution across partitions
    lags = [p["lag"] for p in partition_lags if p["lag"] is not None]
    if lags and len(lags) > 1:
        max_lag = max(lags)
        min_lag = min(lags)
        if max_lag > 0 and max_lag > min_lag * 10:
            diagnoses.append(
                f"Uneven lag distribution: partition lags range from {min_lag:,} to {max_lag:,}. "
                "This may indicate a hot partition or a stuck consumer instance."
            )

    if not diagnoses and total_lag == 0:
        diagnoses.append("Healthy: no lag, consumer is caught up.")

    return diagnoses


def run(group: str = "") -> str:
    """Monitor consumer group lag with operational diagnosis.

    If group is empty, returns all groups. If specified, returns detailed info for that group.
    """
    admin = AdminClient({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "socket.timeout.ms": KAFKA_COMMAND_TIMEOUT * 1000,
    })

    try:
        group_list = admin.list_consumer_groups(request_timeout=KAFKA_COMMAND_TIMEOUT).result()
        all_groups = [g.group_id for g in group_list.valid]
    except Exception as e:
        return json.dumps({"error": f"Failed to list consumer groups: {e}"})

    if group:
        if group not in all_groups:
            return json.dumps({"error": f"Group '{group}' not found. Available: {all_groups}"})
        groups_to_check = [group]
    else:
        groups_to_check = all_groups

    results = []
    for gid in groups_to_check:
        try:
            result = _check_group(admin, gid)
            results.append(result)
        except Exception as e:
            results.append({"group": gid, "error": str(e)})

    return json.dumps({"groups": results}, default=str)


def _check_group(admin: AdminClient, group_id: str) -> dict:
    """Check a single consumer group's lag and generate diagnosis."""
    from confluent_kafka._model import ConsumerGroupTopicPartitions

    consumer = _get_consumer_for_group(group_id)

    try:
        # Get committed offsets
        req = ConsumerGroupTopicPartitions(group_id)
        offsets_result = admin.list_consumer_group_offsets([req])
        group_tp = offsets_result[group_id].result()

        # Get topic metadata for end offsets
        partition_lags = []
        total_lag = 0
        has_active_members = False

        for tp in group_tp.topic_partitions:
            committed = tp.offset
            if committed < 0:
                continue

            # Get high watermark (log-end-offset)
            consumer.assign([TopicPartition(tp.topic, tp.partition)])
            hw = consumer.get_watermark_offsets(
                TopicPartition(tp.topic, tp.partition),
                timeout=KAFKA_COMMAND_TIMEOUT,
            )
            end_offset = hw[1] if hw else committed

            lag = end_offset - committed
            total_lag += lag

            partition_lags.append({
                "topic": tp.topic,
                "partition": tp.partition,
                "committed_offset": committed,
                "end_offset": end_offset,
                "lag": lag,
            })

        # Check for active members
        try:
            desc_result = admin.describe_consumer_groups([group_id])
            desc = desc_result[group_id].result()
            has_active_members = len(desc.members) > 0
        except Exception:
            pass

        diagnosis = _diagnose_group(group_id, total_lag, has_active_members, partition_lags)

        return {
            "group": group_id,
            "description": GROUP_DESCRIPTIONS.get(group_id, ""),
            "total_lag": total_lag,
            "has_active_members": has_active_members,
            "partitions": partition_lags,
            "diagnosis": diagnosis,
        }
    finally:
        consumer.close()
