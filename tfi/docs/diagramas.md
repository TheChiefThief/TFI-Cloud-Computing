# Diagramas de Arquitectura y Linaje (Consignas 2 y 8)

Fuentes editables y exportaciones disponibles en [`diagramas/`](./diagramas/):
* Arquitectura End-to-End: [arquitectura_pipeline.mmd](./diagramas/arquitectura_pipeline.mmd) | [arquitectura_pipeline.svg](./diagramas/arquitectura_pipeline.svg)
* Linaje de Datos: [linaje_datos.mmd](./diagramas/linaje_datos.mmd) | [linaje_datos.svg](./diagramas/linaje_datos.svg)

---

## 1. Arquitectura End-to-End (con formato del dato y latencia esperada por tramo)

```mermaid
flowchart LR
    PUB_TOPIC["Pub/Sub Público<br/>taxirides-realtime<br/>Formato: JSON UTF-8 (~2.000-2.500 msg/s)"] -->|"Pull Streaming<br/>Latencia: < 1s"| PUB_SUB["Suscripción Efímera<br/>taxis-streaming-sub"]
    PUB_SUB -->|"JSON crudo (bytes)<br/>Latencia: 1-3s"| BEAM["Dataflow / Apache Beam<br/>Validación, DLQ, Dedup, Event Time<br/>FixedWindows(60s) + Sessions(300s)<br/>Allowed Lateness: 120s"]

    BEAM -->|"JSONL muestreo / respaldo<br/>Latencia: batch / min"| BRONCE[("Cloud Storage (Bronce)<br/>gs://.../bronce/")]
    BEAM -->|"TaggedOutput JSON -> BQ Row<br/>Latencia: < 5s"| DLQ[("BigQuery (Errores / DLQ)<br/>taxis_errores.dlq_mensajes")]
    BEAM -->|"Solo pickup/dropoff (BQ Row)<br/>Latencia: < 5s"| PLATA[("BigQuery (Plata)<br/>taxis_plata.eventos_viaje")]
    BEAM -->|"Agregado 1 min (BQ Row)<br/>Latencia: 60s + watermark (< 120s)"| ORO_M[("BigQuery (Oro Streaming)<br/>taxis_oro.metricas_minuto")]
    BEAM -->|"Resumen sesión (BQ Row)<br/>Latencia: 300s inactividad + watermark"| ORO_V[("BigQuery (Oro Sesión)<br/>taxis_oro.resumen_viajes")]

    SCHED["Cloud Scheduler<br/>Cron Ventanas + :15 Hora"] -->|"HTTP OAuth2<br/>Disparo programado"| WF["Cloud Workflows<br/>wf-start / wf-stop / wf-enriquecer / wf-reproceso / wf-contingencia"]
    WF -.->|"Crea sub + lanza Flex Template"| BEAM
    WF -->|"CALL SP (SQL)<br/>Latencia: cada 1h (~10-20s)"| SP["BigQuery Stored Procedures<br/>sp_enriquecer_oro / sp_reprocesar_oro"]

    ORO_V -->|"SQL MERGE"| SP
    PLATA -->|"Reproceso SQL"| SP
    GEO[("Public Dataset<br/>new_york_taxi_trips.taxi_zone_geom")] -->|"ST_CONTAINS Geo"| SP
    SP --> ORO_B[("BigQuery (Oro Batch)<br/>viajes_enriquecidos / metricas_hora")]

    CAL["Scheduled Query<br/>5 Controles Calidad (1h)"] --> ORO_CAL[("BigQuery<br/>taxis_oro.auditoria_calidad")]
    BILL[("BigQuery<br/>billing_export")] --> VISTAS["Vistas Semánticas Looker<br/>vw_looker_*"]
    ORO_M --> VISTAS
    ORO_B --> VISTAS
    ORO_CAL --> VISTAS
    DLQ --> VISTAS

    VISTAS -->|"SQL Directo (Refresco 1 min)<br/>Latencia E2E: < 2 min"| LOOKER["Looker Studio<br/>Tablero Operativo y Negocio"]

    BEAM -.->|"Métricas Custom + Logs JSON"| MON["Cloud Monitoring & Logging<br/>2 Dashboards, 4+ Alertas, 2 SLOs"]
    PUB_SUB -.->|"Backlog / Oldest Msg"| MON
    ORO_M -.->|"Freshness / Volume"| MON
```

### Detalle por Tramo: Formato del Dato y Latencia Esperada

| Tramo | Origen → Destino | Formato del dato | Latencia esperada |
| :--- | :--- | :--- | :--- |
| **1. Ingesta** | `taxirides-realtime` → `taxis-streaming-sub` | Mensajes JSON UTF-8 en Pub/Sub | `< 1 s` |
| **2. Lectura y Validación** | Pub/Sub → Dataflow (Apache Beam) | Bytes JSON → `dict` tipado en Python | `1 – 3 s` |
| **3. Bronce y DLQ** | Dataflow → GCS (`bronce/`) y `taxis_errores.dlq_mensajes` | JSONL (GCS) / Fila BigQuery (`STRING`, `TIMESTAMP`) | `< 5 s` (DLQ) / batch |
| **4. Capa Plata** | Dataflow → `taxis_plata.eventos_viaje` | Fila BigQuery tipada (solo `pickup` y `dropoff`) | `< 5 s` |
| **5. Capa Oro Streaming (Minuto)** | Dataflow `FixedWindows(60)` → `taxis_oro.metricas_minuto` | Fila BigQuery agregada por minuto | `60 s` + cierre watermark (`< 120 s` E2E) |
| **6. Capa Oro Sesión (Viaje)** | Dataflow `Sessions(300)` → `taxis_oro.resumen_viajes` | Fila BigQuery consolidada por `ride_id` | `300 s` de inactividad + watermark |
| **7. Capa Oro Batch y Calidad** | `Cloud Scheduler` → `Workflows` → `sp_enriquecer_oro()` / Scheduled Query | Tablas BigQuery enriquecidas (`ST_CONTAINS`) | Cada 1 hora (`~10 – 20 s` ejecución) |
| **8. Servicio BI** | Vistas `vw_looker_*` → Looker Studio | Tabla relacional vía SQL BigQuery | Refresco cada `1 min` (datos `< 2 min`) |

---

## 2. Linaje de Datos (End-to-End)

```mermaid
flowchart TD
    T["Pub/Sub Público: taxirides-realtime<br/>(JSON Streaming)"] --> S["Suscripción: taxis-streaming-sub"]
    T -.->|"Muestreo 10 min / Respaldo"| BR["GCS Bronce: gs://.../bronce/"]
    S --> B["Dataflow Flex Template: taxis-streaming<br/>(Apache Beam Python)"]

    B -->|"Eventos inválidos"| E["BigQuery: taxis_errores.dlq_mensajes"]
    B -->|"pickup y dropoff"| P["BigQuery: taxis_plata.eventos_viaje"]
    B -->|"Ventanas fijas 60s"| OM["BigQuery: taxis_oro.metricas_minuto"]
    B -->|"Ventanas sesión 300s"| OV["BigQuery: taxis_oro.resumen_viajes"]

    OV -->|"MERGE por ride_id"| SP1["SP: sp_enriquecer_oro()"]
    P -->|"Reproceso por rango horario"| SP2["SP: sp_reprocesar_oro()"]
    GEO["BigQuery Público: taxi_zone_geom"] -->|"ST_CONTAINS"| SP1
    GEO -->|"ST_CONTAINS"| SP2

    SP1 --> OVE["BigQuery: taxis_oro.viajes_enriquecidos"]
    SP2 --> OVE
    SP1 --> OMH["BigQuery: taxis_oro.metricas_hora"]
    SP2 --> OMH

    P --> QC["Scheduled Query: 5 Controles Calidad"]
    OV --> QC
    OM --> QC
    QC --> AC["BigQuery: taxis_oro.auditoria_calidad"]

    OM --> V1["Vista: vw_looker_ultimo_minuto / metricas_minuto"]
    OVE --> V2["Vista: vw_looker_viajes"]
    OMH --> V3["Vista: vw_looker_metricas_hora"]
    E --> V4["Vista: vw_looker_dlq_resumen"]
    AC --> V5["Vista: vw_looker_calidad_auditoria"]
    BE["BigQuery: billing_export"] --> V6["Vista: vw_looker_costos_hora"]

    V1 --> LS["Looker Studio: Tablero Principal"]
    V2 --> LS
    V3 --> LS
    V4 --> LS
    V5 --> LS
    V6 --> LS
```
