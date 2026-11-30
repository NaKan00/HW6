import os

BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
CASSANDRA = os.getenv("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3").split(",")
TOPIC = "warehouse-events"
DLQ = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
SUBJECT = f"{TOPIC}-value"
KEY = "warehouse-1"
DC = "datacenter1"
