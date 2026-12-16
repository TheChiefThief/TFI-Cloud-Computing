# Architecture Decision Records (ADR) — TFI Computación en la Nube
Proyecto: `tfi-cloud-taxis-2026` | Cátedra: Computación en la Nube (UTN-FRT)

## ADR-001: Ingesta desacoplada mediante suscripción efímera en Cloud Pub/Sub
* **Estado:** Aceptado
* **Contexto:** El tópico público `projects/pubsub-public-data/topics/taxirides-realtime` emite ~2.000–2.500 msg/s (~8 MB/s) continuamente.
* **Decisión:** Usar una suscripción Pull (`taxis-streaming-sub`) creada únicamente durante las ventanas operativas y eliminada al finalizar.
* **Consecuencias:** Evita costos de retención fuera de ventana y absorbe picos sin pérdida de datos.

## ADR-002: Arquitectura Medallion (Bronce/DLQ, Plata y Oro) en BigQuery y GCS
* **Estado:** Aceptado
* **Contexto:** Guardar crudos los eventos `enroute` durante 24 hs generaría ~190 millones de filas (~40 GB), elevando costos de streaming inserts.
* **Decisión:** Desviar inválidos a `taxis_errores.dlq_mensajes` (Bronce/DLQ), persistir en `taxis_plata.eventos_viaje` únicamente `pickup` y `dropoff` (-85% volumen), y consolidar métricas por minuto y enriquecimiento geoespacial en `taxis_oro`.
* **Consecuencias:** Menor costo de escritura y consultas sub-segundo en Looker Studio.

## ADR-003: Ventanas temporales, Watermarks y datos tardíos en Apache Beam
* **Estado:** Aceptado
* **Contexto:** La telemetría GPS móvil llega desordenada respecto a su `timestamp` de origen (*event time*).
* **Decisión:** Usar *event time* del mensaje, deduplicación, ventanas fijas (*Fixed Windows*) de 1 minuto y `allowed_lateness` de 2 minutos.
* **Consecuencias:** Balance entre frescura del tablero (< 2 min) y exactitud ante demoras de red.

## ADR-004: Orquestación con Cloud Workflows + Cloud Scheduler
* **Estado:** Aceptado
* **Contexto:** Se requiere automatizar encendido/apagado de Dataflow, suscripción Pub/Sub y procedimientos almacenados en BigQuery.
* **Comparativa (us-central1):** Cloud Workflows + Scheduler (**USD 0,00/mes** en capa gratuita) vs. Cloud Composer (**~USD 320–380/mes** por entorno GKE 24x7) vs. Dataform (**USD 0,00/mes**, pero no lanza jobs de Dataflow ni gestiona Pub/Sub).
* **Consecuencias:** Orquestación serverless sin costo fijo y apagado determinístico (`CANCEL` en lugar de `DRAIN` para evitar demoras de hasta 2 hs al cerrar ventanas).

## ADR-005: Dimensionamiento de Workers de Dataflow y FinOps
* **Estado:** Aceptado
* **Contexto:** Presupuesto educativo acotado para corrida continua de 24 horas.
* **Decisión:** Streaming Engine habilitado con 1 worker fijo `e2-medium` (`--num_workers=1 --max_num_workers=1 --autoscaling_algorithm=NONE`), alertas de presupuesto y `billing_export` en BigQuery.
* **Consecuencias:** Gasto horario acotado (~USD 0,04–0,06/h) sin escalados imprevistos.
