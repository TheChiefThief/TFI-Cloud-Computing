# Guía Técnica de Componentes — Carpeta `tfi/`

Este directorio contiene los artefactos de código, infraestructura, SQL, observabilidad y documentación del pipeline streaming **NYC Taxi Rides** (`tfi-cloud-taxis-2026`).

---

## 1. `beam/` — Procesamiento en Streaming (Apache Beam / Dataflow)
* **`pipeline.py`:** Pipeline principal en Python (`--input_mode=local` o `--input_mode=pubsub` contra `taxis-streaming-sub`, con `--project_id`).
  * Valida tipos de datos, coordenadas dentro de Nueva York (`40.4..41.0`, `-74.3..-73.6`), pasajeros (`1..8`), `meter_reading >= 0`, `meter_increment >= 0` y `ride_status`.
  * Envía registros inválidos por `TaggedOutput` a `taxis_errores.dlq_mensajes` con logs JSON estructurados (`MENSAJE_RECHAZADO_DLQ`).
  * Aplica *fan-out* directo a 3 ramas en *event time*: Capa Plata filtrada (`pickup/dropoff`, `-99,48 %` de volumen), `metricas_minuto` (`FixedWindows(60)`, `allowed_lateness=120`, acumulador idempotente por `ride_id`) y `resumen_viajes` (`Sessions(300)` con estado `O(1)`).
  * Publica 4 contadores personalizados: `mensajes_validos`, `mensajes_invalidos`, `mensajes_duplicados`, `mensajes_tardios`.
* **`test_late_data.py`:** Pruebas unitarias en `DirectRunner` con `TestStream` para validar *watermarks*, disparo `ON_TIME` / `LATE`, descarte tras `allowed_lateness=120s` e idempotencia de `CombinadorTotalesMinuto`.
* **`Dockerfile`, `requirements.txt` & `metadata.json`:** Empaquetado como **Dataflow Flex Template** compilado con **Kaniko** en Artifact Registry (`tfi-taxis-repo/taxis-streaming:latest`) y publicado en `gs://tfi-cloud-taxis-2026-tfi-taxis/templates/taxis-streaming.json`.

---

## 2. `orquestacion/` — Automatización Serverless (Cloud Workflows + Scheduler)
* **`start_pipeline.yaml` (`wf-taxis-start`):** Verifica que no exista un job activo, crea `taxis-streaming-sub` de forma idempotente (maneja `409`) y lanza el Flex Template en `us-central1` (`2–4` workers `e2-standard-2`, Streaming Engine).
* **`stop_pipeline.yaml` (`wf-taxis-stop`):** Detiene jobs activos (`CANCEL` por defecto o `DRAIN`) y elimina `taxis-streaming-sub` para evitar retención ociosa.
* **`enriquecer_oro.yaml` (`wf-taxis-enriquecer`):** Invoca `taxis_oro.sp_enriquecer_oro()` en BigQuery (`US`) y realiza *polling* hasta completar.
* **`reproceso.yaml` (`wf-taxis-reproceso`):** Ejecuta `taxis_oro.sp_reprocesar_oro(@fecha_inicio, @fecha_fin)` de forma idempotente.
* **`wf-taxis-contingencia.yaml` & `taxi_schema.json`:** Plan de contingencia controlado con generador sintético en Dataflow ante indisponibilidad del tópico público.
* **`wf_finops_guard.yaml` (`wf-taxis-finops-guard` — Valor Agregado):** Consulta `billing_export` (`us-central1`), `taxis_oro` (`US`) y Dataflow activo; calcula *Unit Economics* (USD / 1.000 viajes) y ejecuta un *Circuit Breaker* automático (`wf-taxis-stop`) si se supera `max_daily_usd` con `dry_run: false`.
* **`setup_scheduler.sh`:** Configura los 4 disparadores cron en **Cloud Scheduler** (`sch-taxis-start`, `sch-taxis-stop`, `sch-taxis-enriquecer`, `sch-taxis-finops-guard`) en `America/Argentina/Buenos_Aires`, pausados por defecto.

---

## 3. `sql/` — Modelo Medallion, Enriquecimiento, Calidad y FinOps en BigQuery
* **`01_crear_tablas.sql` & `01_ddl_oro_batch.sql`:** Esquemas (`CREATE SCHEMA IF NOT EXISTS`) y tablas particionadas/clusterizadas en `taxis_errores`, `taxis_plata` y `taxis_oro`.
* **`02_sp_enriquecer_oro.sql`:** Cruce geoespacial (`ST_CONTAINS`) con `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom`, consolidación horaria e invocación de `sp_ejecutar_calidad()`.
* **`03_sp_reprocesar_oro.sql`:** Recálculo histórico por ventana horaria con `+2h` de *lookahead* y `HAVING MIN(event_timestamp)` para no truncar viajes que cruzan de hora.
* **`04_vistas_looker.sql`:** 6 vistas semánticas `vw_looker_*` en `taxis_oro` (`US`), incluyendo deduplicación en consulta (`QUALIFY ROW_NUMBER()`) y auditoría de calidad.
* **`05_calidad_datos.sql`:** Procedimiento `sp_ejecutar_calidad()` con **6 reglas automáticas (`R1..R6`)** sobre las últimas 24h con podado de particiones.
* **`06_vista_billing.sql`:** Vista `billing_export.vw_looker_costos_hora` en `us-central1`.
* **`07_finops_guard.sql`:** Tabla `taxis_oro.reporte_finops_salud` y vista `vw_looker_finops_salud` para Looker Studio.

---

## 4. `observabilidad/` — Tableros, Alertas y SLOs (Cloud Monitoring)
* **`dashboard_monitoring.json`:** Tablero Nivel 1 (`TFI - Operabilidad Pipeline Taxis`, 9 paneles: Pub/Sub, Dataflow CPU/lag/elementos y BigQuery bytes/errores).
* **`dashboard_calidad_custom.json`:** Tablero Nivel 2 (`TFI - Calidad y Métricas Custom`, 4 paneles: contadores custom Beam, DLQ `taxis_errores`, `data_watermark_age` vs SLO `120s`, filas Oro/min).
* **`alertas_monitoring.json`:** Las 4 políticas de alerta activas (Backlog Pub/Sub `> 10.000`, System Lag `> 180s`, Job Dataflow fallido y Errores DLQ `> 50` filtrados en `taxis_errores`).
* **`slos_monitoring.json`:** Servicio `Pipeline Streaming Taxis NYC` con 2 SLOs (`Frescura <= 120s` al `99,0 %` y `Latencia <= 60s` al `99,5 %`).

---

## 5. `scripts/` y `docs/` — Despliegue Automático y Documentación
* **`scripts/deploy.sh` & `scripts/destroy_all.sh`:** Automatización completa de despliegue (`deploy.sh`) y eliminación integral post-defensa (`destroy_all.sh --confirm`).
* **`docs/caracterizacion_y_requerimientos.md`, `contratos_datos.md`, `diagramas.md` & `diagramas/`:** Perfilamiento empírico de 10 minutos, preguntas de negocio, RNF, contratos formales y diagramas Mermaid/SVG.
* **`docs/evidencia_datos_tardios.md`, `linaje_datos.md`, `postmortems.md`, `adr.md` & `guia_defensa_e_informe.md`:** Evidencias de lateness, linaje/Dataplex, 3 postmortems reales (MTTD/MTTR), 6 ADRs (`ADR-001..006`) y guía para informe y defensa oral.
