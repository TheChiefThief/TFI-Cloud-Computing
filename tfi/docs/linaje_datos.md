# Linaje de Datos y Facturación en BigQuery (Consigna 8)

**Proyecto:** `tfi-cloud-taxis-2026` | **Diagrama fuente y exportado:** [linaje_datos.mmd](./diagramas/linaje_datos.mmd) / [linaje_datos.svg](./diagramas/linaje_datos.svg)

---

## 1. Linaje de Datos End-to-End (Dataplex + Documentación Manual)

### 1.1. Cobertura con Dataplex / Data Catalog vs. Linaje Manual
En Google Cloud, el linaje nativo de **Dataplex Data Lineage** cubre automáticamente las transformaciones SQL dentro de **BigQuery** (por ejemplo, entre tablas base, procedimientos almacenados y vistas), mientras que los tramos previos y posteriores fuera de BigQuery (**Pub/Sub → Dataflow Python → BigQuery** y **BigQuery → Looker Studio**) se documentan en forma manual trazable.

| Tramo del Linaje | Mecanismo | Origen | Transformación / Proceso | Destino |
| :--- | :--- | :--- | :--- | :--- |
| **1. Ingesta cruda (Bronce)** | Manual | `projects/pubsub-public-data/topics/taxirides-realtime` | `scripts/muestreo.py` (suscripción efímera) | `gs://tfi-cloud-taxis-2026-tfi-taxis/bronce/muestra_10min_completa.jsonl` |
| **2. Streaming → DLQ** | Manual | `taxis-streaming-sub` | `ValidarYParsearMensaje` (`TaggedOutput("dlq")`) | `taxis_errores.dlq_mensajes` |
| **3. Streaming → Plata** | Manual | `taxis-streaming-sub` | Filtro `pickup`/`dropoff` + dedup 60s (`CombinePerKey`) | `taxis_plata.eventos_viaje` |
| **4. Streaming → Oro Minuto** | Manual | `taxis-streaming-sub` | `FixedWindows(60)` + `CombinePerKey` + `CombineGlobally.with_fanout(4)` | `taxis_oro.metricas_minuto` |
| **5. Streaming → Oro Sesiones** | Manual | `taxis-streaming-sub` | `Sessions(300)` por `ride_id` + `CombinePerKey` O(1) | `taxis_oro.resumen_viajes` |
| **6. Enriquecimiento Batch** | **BigQuery / Dataplex** | `taxis_oro.resumen_viajes` + `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom` | `sp_enriquecer_oro()` (`MERGE` + `ST_CONTAINS`) | `taxis_oro.viajes_enriquecidos` y `taxis_oro.metricas_hora` |
| **7. Reproceso Histórico** | **BigQuery / Dataplex** | `taxis_plata.eventos_viaje` + `taxi_zone_geom` | `sp_reprocesar_oro(fecha_inicio, fecha_fin)` | `taxis_oro.viajes_enriquecidos` y `taxis_oro.metricas_hora` |
| **8. Auditoría de Calidad** | **BigQuery / Dataplex** | `taxis_plata.eventos_viaje`, `taxis_oro.resumen_viajes`, `taxis_oro.metricas_minuto` | `sp_ejecutar_calidad()` (6 reglas `R1..R6`) | `taxis_oro.auditoria_calidad` |
| **9. Costos (FinOps)** | **BigQuery / Dataplex** | `billing_export.gcp_billing_export_v1_01E7AB_EB7C0A_A13292` | Agregación horaria por servicio | `billing_export.vw_looker_costos_hora` |
| **10. Consumo BI** | Manual | Vistas `taxis_oro.vw_looker_*` y `billing_export.vw_looker_costos_hora` | Conexión SQL directa (refresco 1 min) | Tablero en **Looker Studio** |

---

## 2. Exportación de Facturación a BigQuery y Costo por Hora

* **Tabla de exportación activa (`us-central1`):** `tfi-cloud-taxis-2026.billing_export.gcp_billing_export_v1_01E7AB_EB7C0A_A13292`
* **Vista analítica versionada:** [tfi/sql/06_vista_billing.sql](../sql/06_vista_billing.sql) → `billing_export.vw_looker_costos_hora`
* **Separación regional:** dado que `billing_export` fue creado en `us-central1` y `taxis_oro` en multirregión `US`, la vista de costos reside en `billing_export` y se integra directamente como fuente adicional en Looker Studio para correlacionar **costo bruto/neto por hora** frente a las métricas técnicas del pipeline.
