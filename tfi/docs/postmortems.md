# Reportes Postmortem — Pruebas de Falla Controladas (Consigna 8)
Proyecto: `tfi-cloud-taxis-2026`

## Postmortem #1: Interrupción abrupta del job de Dataflow
* **MTTD (Detección):** `[COMPLETAR MINUTOS]` | **MTTR (Recuperación):** `[COMPLETAR MINUTOS]`
* **Causa:** Cancelación forzada del job activo (`gcloud dataflow jobs cancel`).
* **Detección y recuperación:** Subió el backlog en `taxis-streaming-sub` y se disparó la alerta de job fallido/lag. Al relanzar el Flex Template, Dataflow drenó los mensajes acumulados en Pub/Sub sin pérdida de datos.

## Postmortem #2: Inyección de mensajes inválidos hacia DLQ
* **MTTD (Detección):** `[COMPLETAR MINUTOS]` | **MTTR (Recuperación):** `0 seg (Auto-contenido por diseño DLQ)`
* **Causa:** Inyección de ráfaga con JSON malformado, coordenadas fuera de NYC y tarifas negativas.
* **Detección y recuperación:** Apache Beam aisló los registros mediante `TaggedOutput` hacia `taxis_errores.dlq_mensajes`, emitió logs JSON `MENSAJE_RECHAZADO_DLQ` y disparó la alerta de errores elevados sin afectar Capa Plata ni Oro.

## Postmortem #3: Revocación temporal de permisos IAM (HTTP 403)
* **MTTD (Detección):** `[COMPLETAR MINUTOS]` | **MTTR (Recuperación):** `[COMPLETAR MINUTOS]`
* **Causa:** Remoción temporal de `roles/bigquery.admin` y `roles/bigquery.dataEditor` en la cuenta de servicio operativa.
* **Detección y recuperación:** Cloud Logging registró errores `403 Access Denied` y cayó la frescura de datos. Tras restituir los roles IAM, Dataflow reintentó los lotes retenidos y normalizó la escritura sin pérdida.
