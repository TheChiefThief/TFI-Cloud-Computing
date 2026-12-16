# Guía Técnica de Componentes — Carpeta `tfi/`

Este directorio contiene los artefactos de código, infraestructura, SQL, observabilidad y documentación del pipeline streaming **NYC Taxi Rides** (`tfi-cloud-taxis-2026`).

---

## 1. `beam/` — Procesamiento en Streaming (Apache Beam / Dataflow)
* **`pipeline.py`:** Pipeline principal en Python. Soporta `--input_mode=local` (lectura de JSONL local) y `--input_mode=pubsub` (lectura desde `taxis-streaming-sub`).
  * Valida tipos de datos, coordenadas dentro de Nueva York, pasajeros (`1..8`) y tarifas (`>= 0`).
  * Envía registros inválidos por `TaggedOutput` a `taxis_errores.dlq_mensajes` y emite logs JSON estructurados (`MENSAJE_RECHAZADO_DLQ`).
  * Aplica ventanas fijas de 1 minuto con `allowed_lateness` de 2 minutos y publica 4 contadores personalizados (`mensajes_validos`, `mensajes_invalidos`, `mensajes_duplicados`, `mensajes_tardios`).
* **`test_late_data.py`:** Prueba local para verificar el comportamiento de watermarks y triggers ante eventos fuera de orden.
* **`Dockerfile` & `metadata.json`:** Empaquetado como **Dataflow Flex Template** (`python311-template-launcher-base`) almacenado en Artifact Registry (`tfi-taxis-repo`) y Cloud Storage (`gs://tfi-cloud-taxis-2026-tfi-taxis/templates/taxis-streaming.json`).

---

## 2. `orquestacion/` — Automatización Serverless (Cloud Workflows + Scheduler)
* **`start_pipeline.yaml` (`wf-taxis-start`):** Verifica que no exista un job activo, crea la suscripción `taxis-streaming-sub` y lanza el Flex Template en `us-central1`.
* **`stop_pipeline.yaml` (`wf-taxis-stop`):** Detiene el job activo de Dataflow y elimina la suscripción de Pub/Sub para cortar costos fuera de ventana.
* **`enriquecer_oro.yaml` (`wf-taxis-enriquecer`):** Invoca el procedimiento `taxis_oro.sp_enriquecer_oro()` en BigQuery y espera su finalización mediante *polling*.
* **`reproceso.yaml` (`wf-taxis-reproceso`):** Ejecuta `taxis_oro.sp_reprocesar_oro(@fecha_inicio, @fecha_fin)` para recalcular de forma idempotente cualquier ventana horaria.
* **`setup_scheduler.sh`:** Configura los disparadores cron en **Cloud Scheduler** (`America/Argentina/Buenos_Aires`).

---

## 3. `sql/` — Modelo Medallion, Enriquecimiento y Calidad en BigQuery
* **`01_crear_tablas.sql` & `01_ddl_oro_batch.sql`:** Definición de tablas particionadas y clusterizadas en `taxis_plata`, `taxis_oro` y `taxis_errores`.
* **`02_sp_enriquecer_oro.sql`:** Cruce geoespacial (`ST_CONTAINS`) entre las coordenadas de viaje y `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom` para asignar barrios/zonas de NYC y consolidar métricas horarias.
* **`03_sp_reprocesar_oro.sql`:** Reproceso histórico de Capa Oro a partir de `taxis_plata.eventos_viaje`.
* **`04_vistas_looker.sql`:** Vistas semánticas (`vw_looker_*`) consumidas por Looker Studio para optimizar rendimiento y costos de consulta.
* **`05_calidad_datos.sql`:** Controles automáticos de integridad (tarifas negativas, coordenadas fuera de NYC, pasajeros inválidos, viajes sin cierre y anomalías de volumen).

---

## 4. `observabilidad/` — Tableros y Alertas (Cloud Monitoring)
* **`dashboard_monitoring.json`:** Definición JSON del tablero Nivel 1 (`TFI - Operabilidad Pipeline Taxis`) con métricas nativas de Pub/Sub, Dataflow y BigQuery.
* **`dashboard_calidad_custom.json`:** Definición JSON del tablero Nivel 2 (`TFI - Calidad y Métricas Custom`) con los contadores custom de Beam.
* **`alertas_monitoring.json`:** Exportación de las 4 políticas de alerta activas (Backlog alto en Pub/Sub, System Lag alto en Dataflow, Errores elevados en DLQ y Job Dataflow fallido).

---

## 5. `docs/` — Arquitectura, Contratos y Postmortems
* **`contratos_datos.md`:** Especificación formal de esquemas de entrada, reglas de validación y tablas de salida.
* **`adr.md`:** Registro de las 5 decisiones arquitectónicas principales y comparativa de costos.
* **`diagramas.md`:** Diagramas de arquitectura end-to-end y linaje de datos en sintaxis Mermaid.
* **`postmortems.md`:** Documentación de las 3 pruebas de falla controladas (caída de job, ráfaga DLQ y revocación IAM 403) con sus tiempos de detección (MTTD) y recuperación (MTTR).
EOF