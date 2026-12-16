# Diagramas de Arquitectura y Linaje (Mermaid)

## 1. Arquitectura End-to-End
```mermaid
flowchart LR
    PUB_TOPIC["Pub/Sub Público\ntaxirides-realtime"] --> PUB_SUB["Suscripción Efímera\ntaxis-streaming-sub"]
    PUB_SUB --> BEAM["Dataflow / Apache Beam\n(Validación + Ventanas 1m + Allowed Lateness 2m)"]
    BEAM -- "Inválidos (TaggedOutput)" --> DLQ[("BigQuery: taxis_errores.dlq_mensajes")]
    BEAM -- "pickup / dropoff" --> PLATA[("BigQuery: taxis_plata.eventos_viaje")]
    BEAM -- "Agregados 1m" --> ORO_M[("BigQuery: taxis_oro.metricas_minuto")]
    PLATA --> SP["Stored Procedure\nsp_enriquecer_oro()"]
    GEO[("new_york_taxi_trips\ntaxi_zone_geom")] -- "ST_CONTAINS" --> SP
    SP --> ORO_B[("BigQuery: taxis_oro\nviajes_enriquecidos / metricas_hora")]
    ORO_M --> LOOKER["Looker Studio\n(Tablero 2 Páginas)"]
    ORO_B --> LOOKER
    DLQ --> LOOKER
    BEAM -. "Logs JSON + Métricas Custom" .-> MON["Cloud Monitoring & Logging\n(2 Dashboards, 4 Alertas, 2 SLOs)"]
```

## 2. Linaje de Datos
```mermaid
flowchart TD
    T["taxirides-realtime (Pub/Sub)"] --> S["taxis-streaming-sub"] --> B["Dataflow: taxis-streaming"]
    B --> E["taxis_errores.dlq_mensajes"]
    B --> P["taxis_plata.eventos_viaje"]
    B --> OM["taxis_oro.metricas_minuto"]
    P --> SP["sp_enriquecer_oro()"]
    GEO["taxi_zone_geom"] --> SP
    SP --> OVE["taxis_oro.viajes_enriquecidos"]
    SP --> OMH["taxis_oro.metricas_hora"]
    OM --> LS["Looker Studio Pág. 1"]
    OVE --> LS
    OMH --> LS
    E --> LS2["Looker Studio Pág. 2"]
```