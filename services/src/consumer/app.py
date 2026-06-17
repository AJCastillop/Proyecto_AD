import json
import os
import time

from cassandra.cluster import Cluster
from kafka import KafkaConsumer
from pymongo import MongoClient

from common.events import EventNormalizationError, normalize_payload


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
GPS_TOPIC = os.getenv("GPS_TOPIC", "gps-events")
STATE_TOPIC = os.getenv("STATE_TOPIC", "state-events")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "acme_ev")
CASSANDRA_CONTACT_POINTS = [
    item.strip() for item in os.getenv("CASSANDRA_CONTACT_POINTS", "cassandra").split(",")
]
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "acme_ev")


def build_mongo():
    while True:
        try:
            client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=2000)
            client.admin.command("ping")
            db = client[MONGO_DB]
            db.gps_events.create_index(
                [("timestamp", 1)],
                expireAfterSeconds=2592000,
                name="ttl_30_days",
            )
            db.gps_events.create_index(
                [("vin", 1), ("timestamp", -1)],
                unique=True,
                name="vin_timestamp_unique",
            )
            return client, db
        except Exception as exc:  # pragma: no cover - service retry
            print(f"[consumer] MongoDB aun no disponible: {exc}")
            time.sleep(3)


def build_cassandra():
    while True:
        try:
            cluster = Cluster(CASSANDRA_CONTACT_POINTS)
            session = cluster.connect(CASSANDRA_KEYSPACE)
            return cluster, session
        except Exception as exc:  # pragma: no cover - service retry
            print(f"[consumer] Cassandra aun no disponible: {exc}")
            time.sleep(5)


def build_consumer():
    while True:
        try:
            consumer = KafkaConsumer(
                GPS_TOPIC,
                STATE_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                group_id="acme-ev-consumer",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda data: json.loads(data.decode("utf-8")),
            )
            return consumer
        except Exception as exc:  # pragma: no cover - service retry
            print(f"[consumer] Kafka aun no disponible: {exc}")
            time.sleep(3)


def main():
    mongo_client, mongo_db = build_mongo()
    cassandra_cluster, cassandra_session = build_cassandra()
    consumer = build_consumer()
    insert_state = cassandra_session.prepare(
        """
        INSERT INTO vehicle_states (vin, event_time, battery_pct, is_on, error_code, mileage)
        VALUES (?, ?, ?, ?, ?, ?)
        """
    )

    try:
        for message in consumer:
            payload = message.value
            try:
                event = normalize_payload(payload, message.topic)
            except EventNormalizationError as exc:
                print(f"[consumer] Evento descartado por formato invalido: {exc}. payload={payload}")
                continue

            if event["event_type"] == "gps":
                mongo_db.gps_events.update_one(
                    {"vin": event["vin"], "timestamp": event["timestamp"]},
                    {
                        "$set": {
                            "vin": event["vin"],
                            "timestamp": event["timestamp"],
                            "latitude": event["latitude"],
                            "longitude": event["longitude"],
                            "source_payload": event["raw_payload"],
                        }
                    },
                    upsert=True,
                )
                print(f"[consumer] GPS persistido para {event['vin']}")
            elif event["event_type"] == "state":
                cassandra_session.execute(
                    insert_state,
                    (
                        event["vin"],
                        event["timestamp"],
                        event["battery_pct"],
                        event["is_on"],
                        event["error_code"],
                        event["mileage"],
                    ),
                )
                print(f"[consumer] Estado persistido para {event['vin']}")
    finally:
        consumer.close()
        cassandra_cluster.shutdown()
        mongo_client.close()


if __name__ == "__main__":
    main()
