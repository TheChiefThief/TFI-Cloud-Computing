# Architecture Decision Records (ADR) — TFI Computación en la Nube

**Proyecto GCP:** `tfi-cloud-taxis-2026` | **Región Cómputo:** `us-central1` | **BigQuery Datos:** `US` (`billing_export`: `us-central1`)  
**Cátedra:** Computación en la Nube — UTN-FRT

---

## ADR-001: Ingesta desacoplada mediante tópico público y suscripción efímera en Cloud Pub/Sub
* **Estado:** Aceptado
* **Contexto:** La Consigna 1 exige consumir la fuente oficial en tiempo real `projects/pubsub-public-data/topics/taxirides-realtime`. La caracterización empírica de 10 minutos (`scripts/resumen_muestra_10min.txt`, `445.089` mensajes) midió una tasa media sostenida de **`741,77 msg/s`** en publicación (`749,87 msg/s` en pull, **`162,11 MiB` / 10 min**), con eventos `timestamp` desordenados (`322.886` fuera de orden global).
* **Decisión:**
  1. Mantener el tópico público oficial `taxirides-realtime` como fuente principal (descartando el tópico propio de prueba `taxirides-contingencia` salvo para escenarios de contingencia en `wf-taxis-contingencia`).
  2. Crear la suscripción Pull (`taxis-streaming-sub`) dinámicamente al iniciar cada corrida mediante `wf-taxis-start` y eliminarla explícitamente al finalizar mediante `wf-taxis-stop`.
* **Alternativas descartadas:**
  * *Mantener una suscripción Pull permanente 24x7:* con Dataflow apagado, Pub/Sub acumula hasta 7 días de tráfico (~64M mensajes/día), generando costos de retención y ráfagas innecesarias de backlog al reanudar.
  * *Consumir un tópico propio artificial permanente:* se aparta de la consigna del TFI y agrega costo de publicación continua.
* **Consecuencias:** Desacoplamiento total entre productor y consumidor, cero pérdida durante picos o reinicios breves (validado en Postmortem #1 con `1.141.987` mensajes retenidos y drenados a `~15.500 msg/s`) y `$0,00` de retención fuera de ventana operativa.

---

## ADR-002: Arquitectura Medallion (Bronce GCS / DLQ, Plata Filtrada y Oro Analítica)
* **Estado:** Aceptado
* **Contexto:** En la muestra real de 10 minutos se comprobó que el **`99,48 %`** de los mensajes corresponden a telemetría intermedia `enroute`, mientras que solo el **`0,52 %`** corresponde a eventos de inicio y cierre (`pickup` + `dropoff`). Persistir crudos `~742 msg/s` vía BigQuery Streaming Inserts multiplicaría innecesariamente el gasto de ingesta y almacenamiento en un proyecto educativo.
* **Decisión:**
  * **Capa Bronce (`taxis_errores.dlq_mensajes` + respaldo en GCS):** Desviar todo mensaje malformado o fuera de contrato (`lat/lon` fuera de NYC, `passenger_count` fuera de `1..8`, `meter_reading < 0`, `meter_increment < 0`, `ride_status` inválido) hacia la tabla DLQ mediante `TaggedOutput`, dejando muestras crudas JSONL en Cloud Storage (`gs://tfi-cloud-taxis-2026-tfi-taxis/bronce/`).
  * **Capa Plata (`taxis_plata.eventos_viaje`):** Persistir únicamente eventos `pickup` y `dropoff` válidos (particionados por `DATE(event_timestamp)` y clusterizados por `ride_id, ride_status`), lo que representa una **reducción del `99,48 %` del volumen de escritura en Streaming Inserts** en BigQuery respecto al crudo total.
  * **Capa Oro (`taxis_oro`):** Calcular en streaming métricas agregadas de negocio por minuto (`metricas_minuto`, usando el `100 %` de los eventos válidos incluidos `enroute` para sumar `meter_increment`) y resúmenes de sesión por viaje (`resumen_viajes`), enriqueciendo por hora con polígonos oficiales de NYC (`taxi_zone_geom`) en `viajes_enriquecidos` y `metricas_hora`.
* **Consecuencias:** Ahorro drástico en BigQuery Streaming Inserts, aislamiento inmediato de *poison pills* sin caídas de workers (Postmortem #2: `317` eventos rechazados con MTTR `0 s`) y consultas sub-segundo desde Looker Studio a través de vistas dedicadas (`vw_looker_*`).

---

## ADR-003: Semántica Event-Time, Ventanas Temporales y Idempotencia en Apache Beam
* **Estado:** Aceptado (Refinado tras pruebas en vivo)
* **Contexto:** La muestra real evidenció desorden temporal (`322.886` mensajes fuera de orden global, `110.540` por `ride_id`) y demora de ingesta con p50 `0,005 s`, p95 `0,110 s` y máximo `5,326 s`. Además, una primera prueba en vivo sobre el tópico público (`taxis-streaming-fc4e7354`) demostró que una etapa global previa de deduplicación (`Ventana deduplicar` con `CombinePerKey` sobre el `100 %` de los mensajes) generaba `1,21 millones` de claves y timers simultáneos en estado, saturando memoria en `e2-standard-2`.
* **Decisión:**
  1. Asignar el *event time* real desde el campo `timestamp` del evento (`AsignarEventTime`) inmediatamente tras la validación.
  2. Eliminar la deduplicación global previa y aplicar **fan-out directo en 3 ramas** desde `con_event_time`:
     * **Plata:** filtra primero `pickup/dropoff` (`0,52 %`) y luego deduplica por `(ride_id, ride_status, timestamp)` en `FixedWindows(60)` con `DISCARDING` y `allowed_lateness=120`.
     * **Oro Minuto:** `FixedWindows(60)`, `allowed_lateness=120`, `ACCUMULATING` y trigger `AfterWatermark(late=AfterAny(AfterCount(50), AfterProcessingTime(15)))`. Deduplica por `(point_idx, timestamp)` dentro de `CombinadorMinutoPorViaje` y utiliza un acumulador idempotente por `ride_id` en `CombinadorTotalesMinuto` para impedir que los panes tardíos (`LATE`) dupliquen conteos al re-emitirse.
     * **Oro Viajes:** sesiones `Sessions(300)` por `ride_id` con acumulador `O(1)` (`CombinadorResumenViaje`) y `allowed_lateness=120`.
  3. Mantener deduplicación en consulta mediante `QUALIFY ROW_NUMBER()` en `vw_looker_metricas_minuto` por tratarse de streaming en modo `ACCUMULATING`.
* **Consecuencias:** Frescura habitual < 60 s (cumpliendo los 2 SLOs declarados), eliminación del cuello de botella de memoria en Beam y exactitud garantizada frente a datos tardíos (`tfi/beam/test_late_data.py`).

---

## ADR-004: Orquestación Serverless con Cloud Workflows + Cloud Scheduler (Comparativa Consigna 5)
* **Estado:** Aceptado
* **Contexto:** Se requiere automatizar el ciclo de vida del pipeline streaming (creación de suscripción, inicio/apagado de Dataflow), la ejecución horaria del enriquecimiento geoespacial y auditoría de calidad en BigQuery, el reprocesamiento histórico idempotente y la contingencia.
* **Comparativa de alternativas (`us-central1`, precios de referencia GCP Pricing Calculator):**

| Criterio | **Cloud Workflows + Cloud Scheduler *(Elegida)*** | **Cloud Composer 2 (Airflow gestionado)** | **Dataform (BigQuery Pipelines)** |
| :--- | :--- | :--- | :--- |
| **Funcionalidad** | Orquesta llamadas HTTP/REST a cualquier API de GCP (Pub/Sub, Dataflow Flex Templates, BigQuery, Dataflow list/stop, otros Workflows) con reintentos, branching y parámetros. | Orquesta DAGs Python completos para cualquier servicio GCP o externo con amplio ecosistema de operadores. | Solo transforma tablas/vistas/SQLX dentro de BigQuery; **no** puede crear suscripciones Pub/Sub ni lanzar/cancelar jobs de Dataflow. |
| **Complejidad operativa** | **Baja.** YAML declarativo serverless, sin clústeres, sin mantenimiento de Python/Airflow ni parches. | **Alta.** Clúster GKE subyacente, manejo de entornos Airflow, workers Celery/Kubernetes, DAGs y cold starts de varios minutos. | **Baja** para SQL puro, pero requeriría igualmente otra herramienta externa para orquestar streaming/Pub/Sub. |
| **Costo mensual estimado (`us-central1`)** | **~USD 0,10/mes** (Workflows incluye 5.000 pasos internos gratis/mes; Scheduler incluye 3 jobs gratis/cuenta y USD 0,10/mes por el 4.º job `sch-taxis-finops-guard`). | **~USD 320–380/mes** por entorno `small` mínimo activo 24x7 (supera todo el crédito educativo del TFI en 1 mes). | **USD 0,00/mes** de licencia de orquestación (se paga solo el cómputo de BigQuery). |
| **Portabilidad** | **Media.** Lógicas SQL y Beam desacopladas en archivos estándar; la definición YAML de Workflows es específica de GCP (aunque migrable a Step Functions / Airflow). | **Alta.** DAGs en Apache Airflow estándar portables a MWAA (AWS), Astronomer o self-hosted. | **Media-baja.** Acoplado a dialecto BigQuery SQLX (aunque basado en Git). |

* **Decisión adicional de apagado (`CANCEL` vs `DRAIN`):** Se eligió `JOB_STATE_CANCELLED` (`CANCEL`) como modo por defecto en `wf-taxis-stop` (dejando `mode: "DRAIN"` parametrizable) porque drenar ventanas de sesión de 5 min + `allowed_lateness` puede demorar el cierre de workers y consumir créditos ociosos. Al eliminar luego `taxis-streaming-sub`, el apagado es determinístico en segundos.
* **Consecuencias:** Costo fijo prácticamente nulo, control programático completo desde APIs GCP y arranque/corte predecible de ventanas operativas.

---

## ADR-005: Dimensionamiento de Workers Dataflow, Flex Templates con Kaniko y FinOps
* **Estado:** Aceptado
* **Contexto:** Una prueba inicial con `1` worker `e2-medium` resultaría insuficiente para absorber picos de backfill (~`15.500 msg/s`) y la deduplicación por ventana en streaming, mientras que un escalado ilimitado podría agotar el crédito educativo de USD 300. Asimismo, la imagen base oficial `python311-template-launcher-base` comenzó a utilizar compresión `zstd`, incompatible con el builder heredado `gcr.io/cloud-builders/docker` (`archive/tar: invalid tar header`).
* **Decisión:**
  1. Configurar el Flex Template en `wf-taxis-start` con **`--num_workers=2`**, **`--max_num_workers=4`**, tipo **`e2-standard-2`**, **`disk_size_gb=30`**, **`enable_streaming_engine`** y `experiments=enable_streaming_engine`.
  2. Compilar la imagen Docker de `tfi/beam/Dockerfile` mediante **Kaniko** (`gcr.io/kaniko-project/executor:latest`) en Cloud Build hacia Artifact Registry (`us-central1-docker.pkg.dev/tfi-cloud-taxis-2026/tfi-taxis-repo/taxis-streaming:latest`), que soporta capas `zstd` de forma nativa.
  3. Mantener los disparadores diarios de Cloud Scheduler (`sch-taxis-start` `08:00`, `sch-taxis-stop` `20:00`, `sch-taxis-enriquecer` `:15`, `sch-taxis-finops-guard` `:30`) en estado **`PAUSED`** fuera de las corridas programadas, operando con ventanas continuas acordadas de **8 a 12 horas** y exportación de facturación (`billing_export` + vista `vw_looker_costos_hora`).
* **Consecuencias:** Durante las pruebas en vivo sobre el tópico público (`taxis-streaming-d384dd2f`), el pipeline procesó `1.655.316` eventos válidos con `0` errores de workers y escaló para drenar `1.141.987` mensajes en backlog sin OOM, manteniendo el gasto bruto diario en fracciones de dólar para pruebas cortas (~USD 17,07 acumulados totales de USD 300 disponibles).

---

## ADR-006 *(Valor Agregado)*: FinOps Activo — Circuit Breaker Presupuestario y Unit Economics en Cloud Workflows
* **Estado:** Aceptado
* **Contexto:** La exportación de facturación (`billing_export`) reside en la región `us-central1`, mientras que los datasets analíticos (`taxis_errores`, `taxis_plata`, `taxis_oro`) residen en la multirregión `US` (requerida para cruzar `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom`). Por restricción de BigQuery, una vista SQL estándar no puede hacer `JOIN` entre `us-central1` y `US`. Además, depender únicamente de notificaciones pasivas por correo ante desbordes de gasto no detiene automáticamente un job descontrolado.
* **Decisión:** Implementar **`wf-taxis-finops-guard`** (orquestado en `tfi/orquestacion/wf_finops_guard.yaml` + esquema `tfi/sql/07_finops_guard.sql`):
  1. Consulta de forma desacoplada vía API REST de BigQuery tanto `billing_export` (`location: "us-central1"`) como `taxis_oro` (`location: "US"`), más los jobs activos en Dataflow (`locations/us-central1/jobs?filter=ACTIVE`).
  2. Calcula **Unit Economics** reales: costo bruto/neto de últimas 24 h, crédito restante sobre USD 300, proyección mensual y **USD por cada 1.000 viajes procesados**.
  3. Aplica un **Circuit Breaker automático**: si `costo_bruto_dia_usd > max_daily_usd` (default `15.0` USD) y `dry_run == false`, invoca directamente `wf-taxis-stop` (`mode: "CANCEL"`) para cortar el gasto; si `dry_run == true`, registra `ALERTA_DRY_RUN` para auditoría y demostraciones seguras.
  4. Persiste cada evaluación en `taxis_oro.reporte_finops_salud` y la expone en Looker Studio mediante `vw_looker_finops_salud`, junto con logs estructurados `FINOPS_GUARD_EVALUACION`.
* **Consecuencias:** Integra métricas de negocio (`taxis_oro`) con costos reales (`billing_export`) salvando la barrera multirregión sin duplicar datasets, aporta observabilidad financiera unitaria (`~$0,0092 USD / 1.000 viajes` medido en vivo) y provee un mecanismo activo de protección del crédito educativo con un costo operativo adicional de `~USD 0,10/mes`.
