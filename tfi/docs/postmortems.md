## Análisis Postmortem de Pruebas de Falla Controladas (Consigna 8)

Para validar la capacidad de detección temprana (alertas), aislamiento de errores y recuperación ante incidentes del pipeline `tfi-cloud-taxis-2026`, se ejecutaron tres escenarios de falla controlada midiendo el **MTTD** (*Mean Time To Detect*) y el **MTTR** (*Mean Time To Recover*).

### Resumen Comparativo de Incidentes Provocados

| Escenario de Falla | Alerta Disparada | Tiempo de Detección (MTTD) | Tiempo de Recuperación (MTTR) | Pérdida de Datos |
| :--- | :--- | :---: | :---: | :---: |
| **1. Detención del Job Dataflow** | `TFI - Job Dataflow Fallido` / `Backlog Alto` | `[~2 min]` | `[~4 min]` | Ninguna (retenidos en Pub/Sub) |
| **2. Inyección de Mensajes Inválidos** | `TFI - Errores Elevados en DLQ` | `[~1 min]` | Automática (`[~2 min]`) | Ninguna (aislados en DLQ) |
| **3. Revocación de Permisos IAM** | `TFI - Backlog Alto en PubSub` / `System Lag` | `[~2 min]` | `[~3 min]` | Ninguna (reintento con backoff) |

---

### Postmortem 1: Interrupción Abrupta del Job de Streaming en Dataflow
* **Fecha y Hora de Inicio:** `[15/12/2026 - HH:MM ART]`
* **Severidad:** Crítica (Interrupción total del procesamiento en tiempo real).
* **Causa Raíz:** Cancelación manual controlada del job activo en Cloud Dataflow mediante `gcloud dataflow jobs cancel`, simulando una caída de infraestructura o terminación inesperada del worker.
* **Impacto:** Se detuvo la escritura en `taxis_plata` y `taxis_oro`. Los mensajes entrantes quedaron retenidos de forma segura en la suscripción de Cloud Pub/Sub sin pérdida de información.
* **Detección (MTTD: `[X]` min):** Cloud Monitoring detectó la transición de estado del job (`is_failed > 0`) y el crecimiento de mensajes sin confirmar (`num_undelivered_messages`), disparando la notificación por correo electrónico configurada.
* **Resolución y Recuperación (MTTR: `[Y]` min):** Se relanzó el pipeline de Apache Beam sobre `us-central1`. Una vez aprovisionado el worker, Dataflow consumió el backlog acumulado en Pub/Sub y actualizó las ventanas pendientes en BigQuery.
* **Lecciones Aprendidas / Acción Preventiva:** Automatizar el monitoreo de salud del job mediante Cloud Workflows + Cloud Scheduler para relanzamiento automático ante estados terminales inesperados.

---

### Postmortem 2: Ráfaga de Eventos Corruptos (Poison Pills) hacia la Pipeline
* **Fecha y Hora de Inicio:** `[15/12/2026 - HH:MM ART]`
* **Severidad:** Media (Degradación de calidad de entrada sin caída de servicio).
* **Causa Raíz:** Inyección controlada de un lote de 60 eventos malformados con coordenadas fuera del área metropolitana de Nueva York (`0.0, 0.0`) y tarifas negativas (`-99.5`) en menos de 60 segundos.
* **Impacto:** Cero impacto en la disponibilidad del job ni en la integridad de las tablas analíticas de Capa Oro (`taxis_oro.auditoria_calidad` mantuvo `0` anomalías). Los 60 registros fueron enrutados hacia `taxis_errores.dlq_mensajes`.
* **Detección (MTTD: `[X]` min):** El aumento de inserciones en `dlq_mensajes` superó el umbral de `50 registros/min`, activando la alerta **`TFI - Errores Elevados en DLQ`** y generando logs JSON estructurados con severidad `WARNING` (`MENSAJE_RECHAZADO_DLQ`).
* **Resolución y Recuperación (MTTR: `[Y]` min):** Recuperación **100 % autónoma** gracias al patrón *Dead-Letter Queue* implementado con `beam.pvalue.TaggedOutput` en `ValidarYParsearMensaje`, que evita excepciones no controladas en los workers.
* **Lecciones Aprendidas / Acción Preventiva:** Mantener el aislamiento por `TaggedOutput` y revisar periódicamente los motivos agrupados en `dlq_mensajes` para detectar cambios de esquema en el productor de datos.

---

### Postmortem 3: Revocación del Rol `roles/bigquery.dataEditor` en la Cuenta de Servicio
* **Fecha y Hora de Inicio:** `[15/12/2026 - HH:MM ART]`
* **Severidad:** Alta (Bloqueo de escritura en destino analítico).
* **Causa Raíz:** Eliminación intencional del permiso `roles/bigquery.dataEditor` sobre `${PROJECT_NUMBER}-compute@developer.gserviceaccount.com` mediante `gcloud projects remove-iam-policy-binding`, simulando un cambio erróneo de políticas IAM.
* **Impacto:** Los workers de Dataflow recibieron respuestas `HTTP 403 Forbidden` al intentar ejecutar Streaming Inserts en BigQuery, deteniendo el avance del watermark y acumulando mensajes en Pub/Sub.
* **Detección (MTTD: `[X]` min):** El incremento sostenido de la antigüedad del mensaje más viejo y el retraso interno (`system_lag > 120s`) dispararon las alertas de **Backlog Alto en Pub/Sub** y **System Lag Alto en Dataflow**.
* **Resolución y Recuperación (MTTR: `[Y]` min):** Se restauró el rol `roles/bigquery.dataEditor` a la cuenta de servicio del worker. El mecanismo interno de reintentos con *exponential backoff* de Apache Beam retomó automáticamente las inserciones pendientes en BigQuery sin requerir reiniciar el job.
* **Lecciones Aprendidas / Acción Preventiva:** Gestionar los permisos IAM exclusivamente mediante scripts declarativos versionados en el repositorio (`Infraestructura como Código`) y evitar modificaciones manuales en consola.