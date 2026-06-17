import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
GPS_TOPIC = os.getenv("GPS_TOPIC", "gps-events")
STATE_TOPIC = os.getenv("STATE_TOPIC", "state-events")
GPS_INTERVAL_SECONDS = int(os.getenv("GPS_INTERVAL_SECONDS", "5"))
STATE_INTERVAL_SECONDS = int(os.getenv("STATE_INTERVAL_SECONDS", "10"))
STATE_EVERY_N_LOOPS = max(1, STATE_INTERVAL_SECONDS // max(1, GPS_INTERVAL_SECONDS))

VEHICLES = [
    {"vehicle_id": "VIN00001", "latitude": 14.6349, "longitude": -90.5069},
    {"vehicle_id": "VIN00002", "latitude": 14.6210, "longitude": -90.5230},
    {"vehicle_id": "VIN00003", "latitude": 14.6500, "longitude": -90.4800},
    {"vehicle_id": "VIN00004", "latitude": 14.6100, "longitude": -90.5500},
    {"vehicle_id": "VIN00005", "latitude": 19.4326, "longitude": -99.1332},
    {"vehicle_id": "VIN00006", "latitude": 19.4100, "longitude": -99.1600},
    {"vehicle_id": "VIN00007", "latitude": 19.4500, "longitude": -99.1100},
    {"vehicle_id": "VIN00008", "latitude": 9.9281, "longitude": -84.0907},
    {"vehicle_id": "VIN00009", "latitude": 9.9400, "longitude": -84.1200},
    {"vehicle_id": "VIN00010", "latitude": 9.9000, "longitude": -84.0700},
]

vehicle_runtime = {
    item["vehicle_id"]: {
        "battery_pct": random.randint(55, 100),
        "is_on": random.choice([True, False]),
        "error_code": 0,
        "mileage": round(random.uniform(500, 30000), 1),
    }
    for item in VEHICLES
}


def build_producer() -> KafkaProducer:
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                key_serializer=lambda value: value.encode("utf-8"),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            )
            if not producer.bootstrap_connected():
                raise RuntimeError("Kafka no reporta conexion bootstrap")
            return producer
        except Exception as exc:  # pragma: no cover - service retry
            print(f"[producer] Kafka aun no disponible: {exc}")
            time.sleep(3)


def next_gps_event(item: dict[str, float]) -> dict[str, object]:
    return {
        "id_vehiculo": item["vehicle_id"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "tipo_trama": "GPS",
        "telemetria": {
            "latitud": round(item["latitude"] + random.uniform(-0.02, 0.02), 6),
            "longitud": round(item["longitude"] + random.uniform(-0.02, 0.02), 6),
        },
    }


def next_state_event(vehicle_id: str) -> dict[str, object]:
    runtime = vehicle_runtime[vehicle_id]
    runtime["is_on"] = random.choice([True, True, False])

    if runtime["is_on"]:
        runtime["mileage"] = round(runtime["mileage"] + random.uniform(0.5, 3.5), 1)
        runtime["battery_pct"] = max(5, runtime["battery_pct"] - random.randint(0, 3))
    else:
        runtime["battery_pct"] = min(100, runtime["battery_pct"] + random.randint(0, 1))

    runtime["error_code"] = random.choice([0, 0, 0, 101, 202, 0, 0, 0, 305])

    return {
        "id_vehiculo": vehicle_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "tipo_trama": "ESTADO",
        "telemetria": {
            "estado_bateria_porcentaje": runtime["battery_pct"],
            "encendido": runtime["is_on"],
            "codigo_problema": f"{runtime['error_code']:03d}",
            "kilometraje": runtime["mileage"],
        },
    }


def main():
    producer = build_producer()
    loop = 0

    while True:
        loop += 1
        for item in VEHICLES:
            vehicle_id = item["vehicle_id"]
            gps_event = next_gps_event(item)
            producer.send(GPS_TOPIC, key=vehicle_id, value=gps_event)

            if loop % STATE_EVERY_N_LOOPS == 0:
                state_event = next_state_event(vehicle_id)
                producer.send(STATE_TOPIC, key=vehicle_id, value=state_event)

        producer.flush()
        print(f"[producer] Publicados eventos del ciclo {loop}")
        time.sleep(GPS_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
