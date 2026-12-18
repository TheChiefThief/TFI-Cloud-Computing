# Análisis Postmortem de Pruebas de Falla Controladas (Consigna 8)

Para validar la capacidad de detección temprana (alertas), aislamiento de errores y recuperación ante incidentes del pipeline `tfi-cloud-taxis-2026` sobre el tópico público `taxirides-realtime`, se ejecutaron pruebas de falla controlada midiendo **MTTD** (*Mean Time To Detect*) y **MTTR** (*Mean Time To Recover*).

### Resumen Comparativo de Incidentes Provocados

| Escenario de Falla | Alerta / Señal Activada | Tiempo de Detección (MTTD) | Tiempo de Recuperación (MTTR) | Pérdida de Datos |
| :--- | :--- | :---: | :---: | :---: |
| **1. Detención abrupta del Job Dataflow** | `TFI - Backlog Alto en PubSub` (`> 10.000` msgs) | **~1 min** (cruce de umbral en 1.er min) | **2 min 51 s** a `RUNNING` / **5 min 39 s** a drenado activo | **Ninguna** (1.141.987 msgs retenidos en Pub/Sub) |
| **2. Ráfaga de mensajes inválidos (DLQ)** | `TFI - Errores Elevados en DLQ` (`> 50` filas/60s) + logs `MENSAJE_RECHAZADO_DLQ` | **~1 min** (`234` filas en minuto `23:34Z`) | **0 s (Autónoma)** sin caída ni reinicio | **Ninguna** (aislados en `taxis_errores.dlq_mensajes`) |
| **3. Revocación de roles IAM en SA (`bigquery.*`)** | Cloud Logging `ERROR` (`bigquery_resource` / `Workflow`) + panel `Errores BigQuery` | **0,60 s** en BigQuery (`1,86 s` en Workflow) | **14,04 s** ejecución / **4 min 27 s** operativo total (`1 min 08 s` post-IAM) | **Ninguna** (Capa Oro íntegra y `6/6` reglas `OK`) |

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

### Postmortem 3: Revocación Temporal de Permisos IAM de BigQuery en la Cuenta de Servicio
* **Fecha y Hora de Inicio (`T0`):** `17/12/2026 21:30:53 ART` (`2026-12-18T00:30:53.312Z`)
* **Componente afectado:** Orquestación batch `wf-taxis-enriquecer` (`revision: 000002-5a7`, ejecución `46fcb446-0e5e-46b4-937c-d01e94bbea2d`) → procedimiento `tfi-cloud-taxis-2026.taxis_oro.sp_enriquecer_oro()` ejecutado bajo la cuenta de servicio `386842366237-compute@developer.gserviceaccount.com`.
* **Severidad:** Alta (Bloqueo total de enriquecimiento horario en Capa Oro y controles batch, sin pérdida de datos en streaming).
* **Causa Raíz:** Revocación temporal controlada de permisos IAM de BigQuery en `386842366237-compute@developer.gserviceaccount.com`:
  * En una primera inspección previa de IAM se detectó que revocar únicamente `roles/bigquery.dataEditor` no bloqueaba la operación porque la cuenta de servicio conservaba `roles/bigquery.admin` (privilegio excesivo preexistente).
  * Se revocaron ambos (`roles/bigquery.dataEditor` y `roles/bigquery.admin`) dejando únicamente `roles/bigquery.jobUser`.
* **Impacto:** Al lanzar `wf-taxis-enriquecer`, el job de BigQuery `tfi-cloud-taxis-2026:US.job_I6lp6zrc1CdslVQLZzj_5EUCLUjU` fue rechazado al intentar invocar la rutina (`reason: invalidQuery`, mensaje: `User does not have permission to invoke routine tfi-cloud-taxis-2026.taxis_oro.sp_enriquecer_oro. at [1:6]`), haciendo fallar el paso `lanzar_query` (línea 9 de `main`) en `1,84 s`. No hubo corrupción ni pérdida de datos en `taxis_oro`.
* **Detección (MTTD: `0,60 s` en BigQuery / `1,86 s` en Workflows):**
  * Cloud Logging (`bigquery_resource`, `severity: ERROR`, `status.code: 11`) registró el rechazo a las `2026-12-18T00:30:53.913Z` (**`0,60 s`** desde `T0`), alimentando el panel **Errores BigQuery** en Cloud Monitoring.
  * Cloud Logging (`workflows.googleapis.com/Workflow`, `severity: ERROR`, `OperationError`, `state: FAILED`) registró la caída del workflow a las `2026-12-18T00:30:55.168Z` (**`1,86 s`** desde `T0`).
* **Resolución y Recuperación (MTTR: `14,04 s` ejecución / `1 min 08 s` post-restauración / `4 min 27 s` operativo total):**
  1. A las `21:34:12 ART` (`00:34:12Z`), el propietario del proyecto restauró `roles/bigquery.dataEditor` y `roles/bigquery.admin` mediante `gcloud projects add-iam-policy-binding`.
  2. Se re-ejecutó `wf-taxis-enriquecer` (ejecución `50353ad3-5703-4819-97df-7cb03058281c`, `startTime: 00:35:06.436Z`, `endTime: 00:35:20.476Z`, BigQuery `job_t-crnVzdl7XDbIGRc0I6Qz5sqNHO`), finalizando con `state: SUCCEEDED` en **`14,04 s`**.
  3. La verificación posterior sobre `taxis_oro.auditoria_calidad` (`2026-12-18T00:35:15Z`) confirmó `6/6` reglas (`R1..R6`) en estado `OK` con `0` anomalías, y el reprocesamiento SQL idempotente garantizó integridad completa sin duplicados.
* **Lecciones Aprendidas / Acción Preventiva:**
  * Aplicar estrictamente el **Principio de Menor Privilegio (PoLP)**: remover `roles/bigquery.admin` de la cuenta de servicio de ejecución en un entorno productivo y separar identidades dedicadas por componente (una SA de Dataflow con escritura acotada a `taxis_errores`/`taxis_plata`/`taxis_oro` y una SA de Workflows con permiso acotado de invocación de rutinas y `bigquery.dataEditor` sobre `taxis_oro`).
  * Complementar las métricas de Dataflow/PubSub con alertas basadas en logs (*log-based alerts*) sobre `workflows.googleapis.com/Workflow` (`state="FAILED"`) y `bigquery_resource` (`severity>=ERROR`) para disparo inmediato ante fallos de permisos.
