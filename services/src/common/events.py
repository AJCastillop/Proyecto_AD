from datetime import datetime
from typing import Any


class EventNormalizationError(ValueError):
    pass


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def normalize_payload(payload: dict[str, Any], topic_hint: str | None = None) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise EventNormalizationError("El evento debe ser un objeto JSON")

    if "id_vehiculo" in payload and "telemetria" in payload:
        return _normalize_external_payload(payload)

    if "vin" in payload:
        return _normalize_legacy_payload(payload, topic_hint)

    raise EventNormalizationError("Formato de evento no soportado")


def _normalize_external_payload(payload: dict[str, Any]) -> dict[str, Any]:
    try:
        telemetry = payload.get("telemetria")
        if not isinstance(telemetry, dict):
            raise EventNormalizationError("El campo telemetria debe ser un objeto")

        vehicle_id = str(payload["id_vehiculo"])
        timestamp = parse_timestamp(str(payload["timestamp"]))
        frame_type = str(payload.get("tipo_trama", "")).strip().upper()

        if frame_type == "GPS" or (not frame_type and "latitud" in telemetry):
            return {
                "event_type": "gps",
                "vin": vehicle_id,
                "timestamp": timestamp,
                "latitude": float(telemetry["latitud"]),
                "longitude": float(telemetry["longitud"]),
                "raw_payload": payload,
            }

        if frame_type == "ESTADO" or (not frame_type and "estado_bateria_porcentaje" in telemetry):
            return {
                "event_type": "state",
                "vin": vehicle_id,
                "timestamp": timestamp,
                "battery_pct": int(telemetry["estado_bateria_porcentaje"]),
                "is_on": bool(telemetry["encendido"]),
                "error_code": int(str(telemetry["codigo_problema"])),
                "mileage": float(telemetry["kilometraje"]),
                "raw_payload": payload,
            }
    except KeyError as exc:
        raise EventNormalizationError(f"Falta el campo requerido: {exc.args[0]}") from exc
    except (TypeError, ValueError) as exc:
        raise EventNormalizationError(f"Valor invalido en evento: {exc}") from exc

    raise EventNormalizationError("tipo_trama no soportado")


def _normalize_legacy_payload(payload: dict[str, Any], topic_hint: str | None) -> dict[str, Any]:
    try:
        timestamp = parse_timestamp(str(payload["timestamp"]))
        event_type = _infer_legacy_event_type(payload, topic_hint)

        if event_type == "gps":
            return {
                "event_type": "gps",
                "vin": str(payload["vin"]),
                "timestamp": timestamp,
                "latitude": float(payload["latitude"]),
                "longitude": float(payload["longitude"]),
                "raw_payload": payload,
            }

        return {
            "event_type": "state",
            "vin": str(payload["vin"]),
            "timestamp": timestamp,
            "battery_pct": int(payload["battery_pct"]),
            "is_on": bool(payload["is_on"]),
            "error_code": int(payload["error_code"]),
            "mileage": float(payload["mileage"]),
            "raw_payload": payload,
        }
    except KeyError as exc:
        raise EventNormalizationError(f"Falta el campo requerido: {exc.args[0]}") from exc
    except (TypeError, ValueError) as exc:
        raise EventNormalizationError(f"Valor invalido en evento: {exc}") from exc


def _infer_legacy_event_type(payload: dict[str, Any], topic_hint: str | None) -> str:
    if "latitude" in payload and "longitude" in payload:
        return "gps"

    if all(key in payload for key in ("battery_pct", "is_on", "error_code", "mileage")):
        return "state"

    if topic_hint:
        topic = topic_hint.lower()
        if "gps" in topic:
            return "gps"
        if "state" in topic:
            return "state"

    raise EventNormalizationError("No fue posible inferir el tipo de evento")
