# Contratos de Datos - Pipeline Streaming Taxis NYC (TFI)

Este documento define la estructura oficial de almacenamiento por capas en **Cloud Storage (Bronce)** y **BigQuery** (región `US`, cómputo en `us-central1`). Ningún integrante debe modificar estos nombres sin avisar al resto del equipo, ya que conectan **Dataflow (Apache Beam)**, **SQL Batch**, **Observabilidad** y **Looker Studio**.

---

## 1. Resumen de Capas, Datasets y Tablas

| Capa | Almacenamiento / Dataset | Nombre de Objeto / Tabla | Partición | Descripción |
| :--- | :--- | :--- | :--- | :--- |
| **Bronce (Raw)** | `gs://tfi-cloud-taxis-2026-tfi-taxis/bronce/` | Objetos JSONL comprimidos/muestra | Prefijo fecha / ventana | Eventos crudos JSON sin transformar para caracterización, auditoría y respaldo inicial. |
| **Errores (DLQ)** | `taxis_errores` | `dlq_mensajes` | Sin partición | Mensajes corruptos, malformados o fuera de rango rechazados por Dataflow. |
| **Plata (Silver)** | `taxis_plata` | `eventos_viaje` | `DATE(event_timestamp)` | Eventos limpios y deduplicados filtrados solo a `pickup` y `dropoff`. |
| **Oro (Gold) - Tiempo** | `taxis_oro` | `metricas_minuto` | `DATE(window_start)` | Agregaciones operativas en ventanas fijas (*Fixed Windows*) de 1 minuto. |
| **Oro (Gold) - Viaje** | `taxis_oro` | `resumen_viajes` | `DATE(inicio_viaje)` | Consolidación por `ride_id` usando ventanas de sesión (*Session Windows*). |
| **Oro (Gold) - Batch** | `taxis_oro` | `viajes_enriquecidos` | `DATE(inicio_viaje)` | Viajes deduplicados y enriquecidos geoespacialmente con zonas y barrios NYC. |
| **Oro (Gold) - Hora** | `taxis_oro` | `metricas_hora` | `DATE(hora)` | Agregaciones horarias para evolución temporal y comparación de demanda. |
| **Oro (Gold) - Calidad** | `taxis_oro` | `auditoria_calidad` | Sin partición | Resultados de los controles automáticos de calidad ejecutados por hora. |
| **Oro (Gold) - SP Check** | `taxis_oro` | `calidad_resultados` | Sin partición | Verificación ejecutada al final de `sp_enriquecer_oro()`. |

---

## 2. Esquemas Detallados por Tabla

### 2.1. `taxis_errores.dlq_mensajes`
Destino de la salida paralela (*dead-letter*) para todo mensaje descartado en las validaciones iniciales.

| Columna | Tipo BigQuery | Nullable | Descripción |
| :--- | :--- | :--- | :--- |
| `raw_payload` | `STRING` | NO | Mensaje JSON crudo recibido desde Pub/Sub. |
| `motivo_rechazo` | `STRING` | NO | Descripción del error (ej. `JSON_INVALIDO`, `TARIFA_NEGATIVA`, `COORDENADAS_FUERA_NYC`). |
| `fecha_ingesta` | `TIMESTAMP` | NO | Timestamp UTC en el que Dataflow procesó y rechazó el evento. |

---

### 2.2. `taxis_plata.eventos_viaje`
Almacena los eventos validados y deduplicados cuyo `ride_status` sea `pickup` o `dropoff`.

| Columna | Tipo BigQuery | Nullable | Descripción |
| :--- | :--- | :--- | :--- |
| `ride_id` | `STRING` | NO | Identificador único del viaje. |
| `ride_status` | `STRING` | NO | Estado del evento (`pickup` o `dropoff`). |
| `event_timestamp` | `TIMESTAMP` | NO | Timestamp original del evento (campo `timestamp` del mensaje). |
| `latitude` | `FLOAT64` | NO | Latitud del vehículo (rango válido NYC: `40.4` a `41.0`). |
| `longitude` | `FLOAT64` | NO | Longitud del vehículo (rango válido NYC: `-74.3` a `-73.6`). |
| `meter_reading` | `FLOAT64` | NO | Lectura acumulada del taxímetro en USD (`>= 0`). |
| `passenger_count` | `INT64` | NO | Cantidad de pasajeros (`>= 1` y `<= 8`). |
| `processing_timestamp` | `TIMESTAMP` | NO | Timestamp UTC de salida desde Dataflow hacia BigQuery. |

---

### 2.3. `taxis_oro.metricas_minuto`
Tabla de series temporales alimentada por ventanas fijas de **60 segundos** sobre el *event time*.

| Columna | Tipo BigQuery | Nullable | Descripción |
| :--- | :--- | :--- | :--- |
| `window_start` | `TIMESTAMP` | NO | Inicio de la ventana fija de 1 minuto (UTC). |
| `window_end` | `TIMESTAMP` | NO | Fin de la ventana fija de 1 minuto (UTC). |
| `viajes_en_curso` | `INT64` | NO | Cantidad de `ride_id` distintos activos en esa ventana. |
| `total_pasajeros` | `INT64` | NO | Suma de pasajeros activos en la ventana. |
| `ingresos_estimados` | `FLOAT64` | NO | Suma de `meter_increment` de los eventos válidos procesados en esa ventana de 1 minuto. |
| `ultima_actualizacion` | `TIMESTAMP` | NO | Timestamp UTC en que se emitió el disparo (*trigger*) de la ventana. |

---

### 2.4. `taxis_oro.resumen_viajes`
Tabla consolidada a nivel de viaje individual mediante ventanas de sesión agrupadas por `ride_id`.

| Columna | Tipo BigQuery | Nullable | Descripción |
| :--- | :--- | :--- | :--- |
| `ride_id` | `STRING` | NO | Identificador único del viaje. |
| `inicio_viaje` | `TIMESTAMP` | NO | `MIN(event_timestamp)` registrado en la sesión del viaje. |
| `fin_viaje` | `TIMESTAMP` | NO | `MAX(event_timestamp)` registrado en la sesión del viaje. |
| `duracion_segundos` | `FLOAT64` | NO | Diferencia en segundos entre `fin_viaje` e `inicio_viaje`. |
| `tarifa_final` | `FLOAT64` | NO | Valor máximo de `meter_reading` registrado en el viaje. |
| `lat_origen` | `FLOAT64` | SÍ | Latitud del primer evento (`pickup` o inicial de sesión). |
| `lon_origen` | `FLOAT64` | SÍ | Longitud del primer evento (`pickup` o inicial de sesión). |
| `lat_destino` | `FLOAT64` | SÍ | Latitud del último evento (`dropoff` o cierre de sesión). |
| `lon_destino` | `FLOAT64` | SÍ | Longitud del último evento (`dropoff` o cierre de sesión). |
| `pasajeros` | `INT64` | NO | Cantidad de pasajeros declarados en el viaje. |

---

### 2.5. Tablas Batch y Auditoría en `taxis_oro`
* **`viajes_enriquecidos`:** Consolida `resumen_viajes` mediante `MERGE` por `ride_id`, agregando `zona_origen`, `barrio_origen`, `zona_destino`, `barrio_destino` (`STRING`) mediante `ST_CONTAINS` sobre `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom`, más `fecha_procesamiento` (`TIMESTAMP`).
* **`metricas_hora`:** Agregación por `hora` (`TIMESTAMP`, particionada por `DATE(hora)`) con `total_viajes` (`INT64`), `total_pasajeros` (`INT64`), `ingresos_totales` (`FLOAT64`), `duracion_promedio_seg` (`FLOAT64`), `tarifa_promedio` (`FLOAT64`) y `ultima_actualizacion` (`TIMESTAMP`).
* **`auditoria_calidad`:** Historial de los controles automáticos de calidad (`fecha_ejecucion`, `regla`, `capa_evaluada`, `registros_anomalia`, `estado`, `detalle`).

---

## 3. Reglas de Validación Acordadas (Dataflow)
Todo mensaje entrante desde `projects/pubsub-public-data/topics/taxirides-realtime` debe cumplir estas reglas para pasar a Plata/Oro; caso contrario se deriva a `taxis_errores.dlq_mensajes`:
1. **Estructura JSON:** Parseable como objeto JSON con presencia obligatoria de `ride_id`, `ride_status`, `timestamp`, `latitude`, `longitude`, `meter_reading`, `meter_increment` y `passenger_count`.
2. **Estado válido:** `ride_status` debe pertenecer a `{'pickup', 'enroute', 'dropoff'}`.
3. **Coordenadas geográficas:** `40.4 <= latitude <= 41.0` y `-74.3 <= longitude <= -73.6`.
4. **Valores numéricos:** `meter_reading >= 0`, `meter_increment >= 0` y `1 <= passenger_count <= 8`.