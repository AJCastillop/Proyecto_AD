import json
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import jwt
import psycopg
from cassandra.cluster import Cluster
from cassandra.query import dict_factory
from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from kafka import KafkaProducer
from psycopg.rows import dict_row
from pydantic import BaseModel
from pymongo import MongoClient
from starlette.responses import FileResponse

from common.events import EventNormalizationError, normalize_payload


POSTGRES_DSN = (
    f"host={os.getenv('PGHOST', 'postgres')} "
    f"port={os.getenv('PGPORT', '5432')} "
    f"dbname={os.getenv('POSTGRES_DB', 'acme_ev')} "
    f"user={os.getenv('POSTGRES_USER', 'acme')} "
    f"password={os.getenv('POSTGRES_PASSWORD', 'acme123')}"
)
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "acme_ev")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
GPS_TOPIC = os.getenv("GPS_TOPIC", "gps-events")
STATE_TOPIC = os.getenv("STATE_TOPIC", "state-events")
CASSANDRA_CONTACT_POINTS = [
    item.strip() for item in os.getenv("CASSANDRA_CONTACT_POINTS", "cassandra").split(",")
]
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "acme_ev")
JWT_SECRET = os.getenv("JWT_SECRET", "change-me-in-real-environments")
JWT_ALGORITHM = "HS256"
JWT_EXPIRE_MINUTES = int(os.getenv("JWT_EXPIRE_MINUTES", "480"))
STATIC_DIR = Path(__file__).resolve().parent / "static"

bearer_scheme = HTTPBearer(auto_error=False)


class LoginRequest(BaseModel):
    username: str
    password: str


def wait_for_service(name: str, check_fn, retries: int = 30, delay: int = 2):
    last_error = None
    for _ in range(retries):
        try:
            return check_fn()
        except Exception as exc:  # pragma: no cover - startup retry
            last_error = exc
            time.sleep(delay)
    raise RuntimeError(f"No fue posible conectar a {name}: {last_error}") from last_error


def pg_connect():
    return psycopg.connect(POSTGRES_DSN, row_factory=dict_row)


def verify_postgres():
    with pg_connect() as conn:
        conn.execute("SELECT 1")


def build_kafka_producer() -> KafkaProducer:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    if not producer.bootstrap_connected():
        raise RuntimeError("Kafka no reporta conexion bootstrap")
    return producer


def create_access_token(user: dict[str, Any]) -> str:
    now = datetime.now(timezone.utc)
    payload = {
        "sub": user["username"],
        "role": user["role"],
        "owner_id": user.get("owner_id"),
        "branch_id": user.get("branch_id"),
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=JWT_EXPIRE_MINUTES)).timestamp()),
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def normalize(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, list):
        return [normalize(item) for item in value]
    if isinstance(value, dict):
        return {key: normalize(item) for key, item in value.items()}
    return value


def fetch_one(query: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    with pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchone()


def fetch_all(query: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    with pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchall()


def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> dict[str, Any]:
    if credentials is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token requerido",
        )

    try:
        return jwt.decode(
            credentials.credentials,
            JWT_SECRET,
            algorithms=[JWT_ALGORITHM],
        )
    except jwt.PyJWTError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token invalido o expirado",
        ) from exc


def ensure_owner_access(vin: str, user: dict[str, Any]) -> dict[str, Any]:
    vehicle = fetch_one(
        "SELECT vin, owner_id, branch_id FROM vehicles WHERE vin = %s",
        (vin,),
    )
    if vehicle is None:
        raise HTTPException(status_code=404, detail="Vehiculo no encontrado")

    if user["role"] == "admin":
        return vehicle
    if user["role"] != "owner" or vehicle["owner_id"] != user.get("owner_id"):
        raise HTTPException(status_code=403, detail="No autorizado para este VIN")
    return vehicle


def ensure_branch_access(branch_id: int, user: dict[str, Any]):
    if user["role"] == "admin":
        return
    if user["role"] != "branch" or user.get("branch_id") != branch_id:
        raise HTTPException(status_code=403, detail="No autorizado para esta sede")


@asynccontextmanager
async def lifespan(app: FastAPI):
    wait_for_service("PostgreSQL", verify_postgres)

    mongo_client = wait_for_service(
        "MongoDB",
        lambda: MongoClient(MONGO_URI, serverSelectionTimeoutMS=2000),
    )
    mongo_client.admin.command("ping")
    mongo_db = mongo_client[MONGO_DB]

    kafka_producer = wait_for_service("Kafka", build_kafka_producer)

    cassandra_cluster = wait_for_service(
        "Cassandra",
        lambda: Cluster(CASSANDRA_CONTACT_POINTS),
    )
    cassandra_session = cassandra_cluster.connect(CASSANDRA_KEYSPACE)
    cassandra_session.row_factory = dict_factory

    app.state.mongo = mongo_db
    app.state.kafka_producer = kafka_producer
    app.state.cassandra_cluster = cassandra_cluster
    app.state.cassandra_session = cassandra_session
    yield
    kafka_producer.close()
    cassandra_cluster.shutdown()
    mongo_client.close()


app = FastAPI(
    title="ACME EV Demo API",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/", include_in_schema=False)
def dashboard():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/health")
def health():
    verify_postgres()
    app.state.mongo.command("ping")
    app.state.cassandra_session.execute("SELECT release_version FROM system.local")
    return {"status": "ok"}


@app.post("/api/v1/auth/login")
def login(payload: LoginRequest):
    user = fetch_one(
        """
        SELECT username, password, role, owner_id, branch_id
        FROM users
        WHERE username = %s
        """,
        (payload.username,),
    )

    if user is None or user["password"] != payload.password:
        raise HTTPException(status_code=401, detail="Credenciales invalidas")

    token = create_access_token(user)
    return {
        "access_token": token,
        "token_type": "bearer",
        "role": user["role"],
        "owner_id": user["owner_id"],
        "branch_id": user["branch_id"],
    }


@app.get("/api/v1/vehicles")
def list_vehicles(user: dict[str, Any] = Depends(get_current_user)):
    if user["role"] == "owner":
        rows = fetch_all(
            """
            SELECT vin, model, year, owner_id, branch_id
            FROM vehicles
            WHERE owner_id = %s
            ORDER BY vin
            """,
            (user["owner_id"],),
        )
    elif user["role"] == "branch":
        rows = fetch_all(
            """
            SELECT vin, model, year, owner_id, branch_id
            FROM vehicles
            WHERE branch_id = %s
            ORDER BY vin
            """,
            (user["branch_id"],),
        )
    else:
        rows = fetch_all(
            """
            SELECT vin, model, year, owner_id, branch_id
            FROM vehicles
            ORDER BY vin
            """
        )
    return {"count": len(rows), "data": rows}


@app.post("/api/v1/ingest", status_code=status.HTTP_202_ACCEPTED)
def ingest_event(
    payload: dict[str, Any],
    user: dict[str, Any] = Depends(get_current_user),
):
    if user["role"] != "admin":
        raise HTTPException(status_code=403, detail="Solo admin puede publicar eventos")

    try:
        event = normalize_payload(payload)
    except EventNormalizationError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    topic = GPS_TOPIC if event["event_type"] == "gps" else STATE_TOPIC
    app.state.kafka_producer.send(topic, key=event["vin"], value=payload)
    app.state.kafka_producer.flush()

    return {
        "status": "accepted",
        "topic": topic,
        "event_type": event["event_type"],
        "vehicle_id": event["vin"],
        "timestamp": event["timestamp"].isoformat(),
    }


@app.get("/api/v1/vehicle/{vin}/gps")
def get_gps_events(
    vin: str,
    limit: int = Query(default=100, ge=1, le=500),
    user: dict[str, Any] = Depends(get_current_user),
):
    ensure_owner_access(vin, user)
    docs = list(
        app.state.mongo.gps_events.find(
            {"vin": vin},
            projection={"_id": 0},
        )
        .sort("timestamp", -1)
        .limit(limit)
    )
    return {
        "vin": vin,
        "count": len(docs),
        "data": normalize(docs),
    }


@app.get("/api/v1/branch/{branch_id}/states")
def get_branch_states(
    branch_id: int,
    hours: int = Query(default=24, ge=1, le=168),
    limit_per_vehicle: int = Query(default=50, ge=1, le=500),
    user: dict[str, Any] = Depends(get_current_user),
):
    ensure_branch_access(branch_id, user)

    vehicle_rows = fetch_all(
        "SELECT vin FROM vehicles WHERE branch_id = %s ORDER BY vin",
        (branch_id,),
    )
    if not vehicle_rows:
        return {"branch_id": branch_id, "count": 0, "data": []}

    since = datetime.now(timezone.utc) - timedelta(hours=hours)
    query = app.state.cassandra_session.prepare(
        """
        SELECT vin, event_time, battery_pct, is_on, error_code, mileage
        FROM vehicle_states
        WHERE vin = ? AND event_time >= ?
        LIMIT ?
        """
    )

    results: list[dict[str, Any]] = []
    for row in vehicle_rows:
        items = app.state.cassandra_session.execute(
            query,
            (row["vin"], since, limit_per_vehicle),
        )
        results.extend(normalize(list(items)))

    results.sort(key=lambda item: item["event_time"], reverse=True)
    return {
        "branch_id": branch_id,
        "count": len(results),
        "data": results,
    }
