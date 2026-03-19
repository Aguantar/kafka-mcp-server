"""Kafka admin client wrapper using confluent-kafka."""

from confluent_kafka.admin import AdminClient, TopicMetadata

from .config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_COMMAND_TIMEOUT


def get_admin_client() -> AdminClient:
    return AdminClient({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "socket.timeout.ms": KAFKA_COMMAND_TIMEOUT * 1000,
    })
