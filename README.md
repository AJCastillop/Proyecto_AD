# ACME EV Docker MVP

Infraestructura sencilla en Docker para el proyecto **Arquitectura de Datos para la Movilidad Inteligente de ACME EV**, alineada con la documentación encontrada en el repositorio.

## Qué implementa

Esta versión aterriza el prototipo pedido por el informe:

- Ingesta de eventos sintéticos de **GPS** y **Estado**.
- Ingesta de eventos reales en formato JSON ACME EV.
- Streaming con **Kafka**.
- Catálogo transaccional en **PostgreSQL**.
- Persistencia de GPS con retención de 30 días en **MongoDB**.
- Persistencia de estados con retención de 365 días en **Cassandra**.
- API **FastAPI** con autenticación JWT para consultar:
  - GPS por propietario.
  - Estados por sucursal.
  - Publicación de eventos de entrada hacia Kafka.

## Decisión de alcance

El documento menciona una arquitectura Lambda completa con Spark y Data Lake. Para mantener esta entrega realmente sencilla y ejecutable localmente, este MVP cubre primero los entregables funcionales del prototipo:

- ingesta de GPS y estados,
- recuperación para cliente,
- recuperación para sede.

La capa batch puede añadirse después con `Spark + MinIO/Parquet` sin romper esta base.

## Arquitectura

```mermaid
flowchart LR
    P["Producer sintético"] --> K["Kafka"]
    K --> C["Consumer"]
    C --> M["MongoDB<br/>GPS 30 días"]
    C --> S["Cassandra<br/>Estados 365 días"]
    A["FastAPI"] --> PG["PostgreSQL<br/>usuarios, dueños, vehículos, sucursales"]
    A --> M
    A --> S
```

## Estructura

```text
.
|-- docker-compose.yml
|-- infra
|   |-- cassandra
|   |-- mongo
|   `-- postgres
`-- services
    |-- Dockerfile
    |-- requirements.txt
    `-- src
        |-- api
        |-- consumer
        `-- producer
```

## Cómo levantarlo

1. Opcionalmente copia `.env.example` a `.env` y ajusta credenciales o puertos.
2. Levanta el stack:

```bash
docker compose up --build
```

3. La API quedará disponible en:

- [http://localhost:8000/](http://localhost:8000/) UI de demostración
- [http://localhost:8000/docs](http://localhost:8000/docs)
- [http://localhost:8000/health](http://localhost:8000/health)

## Credenciales demo

- `admin / admin123`
- `owner_ana / owner123`
- `owner_luis / owner123`
- `owner_maria / owner123`
- `branch_gt / branch123`
- `branch_mx / branch123`
- `branch_cr / branch123`

## Flujo de prueba rápido

### 1. Obtener token

```bash
curl -X POST http://localhost:8000/api/v1/auth/login \
  -H "Content-Type: application/json" \
  -d "{\"username\":\"owner_ana\",\"password\":\"owner123\"}"
```

Para ingesta usa `admin / admin123`.

### 2. Ingestar un JSON de ubicación tal como entra

```bash
curl -X POST http://localhost:8000/api/v1/ingest \
  -H "Authorization: Bearer TU_TOKEN_ADMIN" \
  -H "Content-Type: application/json" \
  --data @Ubicacion_Vehiculo.json
```

### 3. Ingestar un JSON de estado tal como entra

```bash
curl -X POST http://localhost:8000/api/v1/ingest \
  -H "Authorization: Bearer TU_TOKEN_ADMIN" \
  -H "Content-Type: application/json" \
  --data @Estado_Vehiculo.json
```

### 4. Listar vehículos visibles para ese usuario

```bash
curl http://localhost:8000/api/v1/vehicles \
  -H "Authorization: Bearer TU_TOKEN"
```

### 5. Consultar GPS del cliente

```bash
curl http://localhost:8000/api/v1/vehicle/VIN00001/gps \
  -H "Authorization: Bearer TU_TOKEN"
```

### 6. Consultar estados de sucursal

```bash
curl "http://localhost:8000/api/v1/branch/1/states?hours=24&limit_per_vehicle=20" \
  -H "Authorization: Bearer TU_TOKEN_DE_BRANCH"
```

## Formato JSON soportado en la entrada

### Ubicación

```json
{
  "id_vehiculo": "EV-ACME-10243",
  "timestamp": "2026-05-16T13:00:00Z",
  "tipo_trama": "GPS",
  "telemetria": {
    "latitud": 14.6349,
    "longitud": -90.5069
  }
}
```

### Estado

```json
{
  "id_vehiculo": "EV-ACME-10243",
  "timestamp": "2026-05-16T13:01:00Z",
  "tipo_trama": "ESTADO",
  "telemetria": {
    "estado_bateria_porcentaje": 78,
    "encendido": true,
    "codigo_problema": "000",
    "kilometraje": 12450.3
  }
}
```

La ingesta también conserva compatibilidad con el formato plano anterior del prototipo para no romper pruebas existentes.

## Servicios incluidos

- `postgres`: catálogo transaccional y usuarios demo.
- `mongodb`: almacenamiento de GPS con índice TTL a 30 días.
- `cassandra`: almacenamiento de estados con TTL a 365 días.
- `kafka`: broker de eventos.
- `kafka-init`: creación automática de topics.
- `cassandra-init`: creación automática de keyspace y tabla.
- `producer`: generador de datos sintéticos.
- `consumer`: lector de Kafka y persistencia.
- `api`: endpoints de consulta y autenticación.

## Notas importantes

- Las contraseñas están en texto plano porque esto es una maqueta académica. Si lo convierten en entrega final más formal, conviene migrar a hash (`bcrypt`) y secretos reales.
- El `producer` usa intervalos cortos por defecto (`5s` GPS, `10s` estados) para que la demo se llene rápido. Se pueden ajustar en `.env`.
- El diseño conserva la separación SQL/NoSQL/streaming que sugiere la documentación del proyecto, pero evitando complejidad innecesaria para una primera entrega operativa.
