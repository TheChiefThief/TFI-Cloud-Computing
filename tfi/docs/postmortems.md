# Análisis Postmortem de Pruebas de Falla Controladas (Consigna 8)

Para validar la capacidad de detección temprana (alertas), aislamiento de errores y recuperación ante incidentes del pipeline `tfi-cloud-taxis-2026` sobre el tópico público `taxirides-realtime`, se ejecutaron pruebas de falla controlada midiendo **MTTD** (*Mean Time To Detect*) y **MTTR** (*Mean Time To Recover*).

### Resumen Comparativo de Incidentes Provocados

| Escenario de Falla | Alerta / Señal Activada | Tiempo de Detección (MTTD) | Tiempo de Recuperación (MTTR) | Pérdida de Datos |
| :--- | :--- | :---: | :---: | :---: |
| **1. Detención abrupta del Job Dataflow** | `TFI - Backlog Alto en PubSub` (`> 10.000` msgs) | **~1 min** (cruce de umbral en 1.er min) | **2 min 51 s** a `RUNNING` / **5 min 39 s** a drenado activo | **Ninguna** (1.141.987 msgs retenidos en Pub/Sub) |
| **2. Ráfaga de mensajes inválidos (DLQ)** | `TFI - Errores Elevados en DLQ` (`> 50` filas/60s) + logs `MENSAJE_RECHAZADO_DLQ` | **~1 min** (`234` filas en minuto `23:34Z`) | **0 s (Autónoma)** sin caída ni reinicio | **Ninguna** (aislados en `taxis_errores.dlq_mensajes`) |
| **3. Revocación de rol IAM en SA** | `TFI - Backlog Alto en PubSub` / `System Lag` | *Pendiente Fase 4B (ejecución con IAM admin)* | *Pendiente Fase 4B* | — |

---

### Postmortem 1: Interrupción Abrupta del Job de Streaming en Dataflow
* **Fecha y Hora de Inicio (`T0`):** `17/12/2026 21:03:04 ART` (`2026-12-18T00:03:04Z`)
* **Job afectado:** `taxis-streaming-d384dd2f` (`2026-12-17_15_48_47-8066319599167881017`)
* **Severidad:** Crítica (Interrupción total del procesamiento en tiempo real).
* **Causa Raíz:** Cancelación manual controlada mediante `gcloud dataflow jobs cancel` manteniendo activa la suscripción `taxis-streaming-sub`, simulando la caída del job sin pérdida de suscripción.
* **Impacto:** Se detuvo la escritura hacia `taxis_plata` y `taxis_oro`. La suscripción `taxis-streaming-sub` retuvo todo el tráfico entrante sin pérdida de información (`173.892` → `221.703` → `1.141.987` mensajes pendientes y `oldest_unacked_message_age = 523s`).
* **Detección (MTTD: `~1 min` de cruce de umbral, confirmación `2 min` en política):** En el primer minuto tras cancelar (`00:04:00Z`), `pubsub.googleapis.com/subscription/num_undelivered_messages` subió a `221.703` (muy por encima del umbral `> 10.000` de `TFI - Backlog Alto en PubSub`, cuya ventana de confirmación es `120s`). *(Nota técnica: al ser cancelación manual, Dataflow reporta `JOB_STATE_CANCELLED` y no `is_failed`; para fallas internas de worker también cubre `TFI - Job Dataflow Fallido`).*
* **Resolución y Recuperación (MTTR: `2 min 51 s` a `RUNNING` / `5 min 39 s` a drenado efectivo):**
  1. Se ejecutó `gcloud workflows run wf-taxis-start` a las `21:06:32 ART` (`00:06:32Z`), lanzando `taxis-streaming-1d215c2a` (`2026-12-17_16_06_35-16791883366811306639`).
  2. El job alcanzó `JOB_STATE_RUNNING` a las `21:09:23 ART` (`00:09:23Z` → **2 min 51 s**).
  3. A las `21:12:11 ART` (`00:12:11Z` → **5 min 39 s**) inició el drenado efectivo, procesando `475` → `364.143` → **`829.571` mensajes válidos en 60 segundos** (~15.500 msg/s).
* **Lecciones Aprendidas / Acción Preventiva:** Usar `wf-taxis-start` permite reanudar en < 6 minutos manteniendo intacta la suscripción existente (`409` ignorado de forma idempotente) y absorber ráfagas acumuladas sin pérdida de datos.

---

### Postmortem 2: Ráfaga de Eventos Inválidos (Poison Pills) hacia el Pipeline
* **Fecha y Hora de Inicio (`T0`):** `17/12/2026 20:34:27 ART` (`2026-12-17T23:34:27Z`)
* **Severidad:** Media (Degradación de calidad de entrada sin caída de servicio).
* **Causa Raíz:** Ráfaga de **317 eventos inválidos** reales detectados en el stream público (`215` con `PASAJEROS_INVALIDOS` y `102` con `TARIFA_NEGATIVA`) entre las `23:34:27Z` y las `23:36:43Z`.
* **Impacto:** Cero impacto en disponibilidad ni en integridad de Capa Plata/Oro (`taxis_oro.auditoria_calidad` mantuvo `0` anomalías en `R1..R6`). Los 317 registros fueron enrutados por `TaggedOutput` hacia `taxis_errores.dlq_mensajes`.
* **Detección (MTTD: `~1 min`):** En el minuto `23:34:00Z` ingresaron **`234` filas** (`152` + `82`) a `taxis_errores.dlq_mensajes` (y **`72` filas** en `23:35:00Z`), superando el umbral de `> 50` filas en `60s` de **`TFI - Errores Elevados en DLQ`** y emitiendo logs JSON estructurados `MENSAJE_RECHAZADO_DLQ` (`severity: WARNING`).
* **Resolución y Recuperación (MTTR: `0 s` — Autónoma):** Recuperación 100 % automática gracias al patrón *Dead-Letter Queue* en `ValidarYParsearMensaje` (`pipeline.py`), que evita excepciones fatales en los workers mientras procesaba `1.216.613` mensajes válidos en paralelo.
* **Lecciones Aprendidas / Acción Preventiva:** Filtrar `TFI - Errores Elevados en DLQ` estrictamente por `resource.labels.dataset_id = "taxis_errores"` evita falsos positivos con escrituras normales de Plata y Oro.

---

### Postmortem 3: Revocación Temporal de `roles/bigquery.dataEditor` en la Cuenta de Servicio
* **Estado:** Pendiente de ejecución controlada en **Fase 4B** *(requiere ejecutar `gcloud projects remove-iam-policy-binding` / `add-iam-policy-binding` desde una cuenta con `roles/resourcemanager.projectIamAdmin` u `owner` sobre `386842366237-compute@developer.gserviceaccount.com`)*.
* **Comportamiento esperado a validar:** workers reciben `HTTP 403 Forbidden` en BigQuery Streaming Inserts, se dispara `TFI - Backlog Alto en PubSub` / `System Lag`, y al restaurar el rol Apache Beam retoma mediante *exponential backoff* sin pérdida de datos.
