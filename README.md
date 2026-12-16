# Pipeline ETL en Streaming con Observabilidad en Google Cloud — NYC Taxi Rides

**Universidad Tecnológica Nacional — Facultad Regional Tucumán (UTN-FRT)**  
**Carrera:** Ingeniería en Sistemas de Información  
**Cátedra:** Computación en la Nube — **Docente:** Dr. Pedro Bernabé Araujo  
**Proyecto GCP:** `tfi-cloud-taxis-2026` | **Región:** `us-central1` (BigQuery: `US`)

---

## 1. Descripción General y Arquitectura

Pipeline de procesamiento de datos en tiempo real que ingiere eventos simulados de viajes de taxi en Nueva York desde el tópico público de Pub/Sub (`projects/pubsub-public-data/topics/taxirides-realtime`), los valida, deduplica y agrega mediante **Apache Beam / Cloud Dataflow**, los persiste siguiendo una arquitectura **Medallion (Bronce/DLQ, Plata y Oro)** en **BigQuery** y **Cloud Storage**, automatiza su ciclo de vida con **Cloud Workflows + Cloud Scheduler**, y expone métricas de negocio y calidad en **Looker Studio** junto con observabilidad integral en **Cloud Monitoring**, **Cloud Logging** y **Dataplex**.

### Flujo de Datos
1. **Ingesta (`Pub/Sub`):** Suscripción Pull dedicada (`taxis-streaming-sub`) creada únicamente durante las ventanas operativas.
2. **Procesamiento en Streaming (`Dataflow / Apache Beam`):**
   - Parseo de JSON y validación de esquema, coordenadas dentro de NYC, cantidad de pasajeros y tarifas no negativas.
   - **Salida paralela (Dead-Letter Queue):** Los eventos inválidos se desvían a `taxis_errores` en BigQuery con el motivo del rechazo.
   - Asignación de *event time* (`timestamp`), deduplicación, ventanas fijas de 1 minuto con `allowed_lateness` de 2 minutos y contadores personalizados (`mensajes_validos`, `mensajes_invalidos`, `mensajes_duplicados`, `mensajes_tardios`).
   - **Capa Plata (`taxis_plata.eventos_viaje`):** Almacena únicamente eventos `pickup` y `dropoff`.
   - **Capa Oro (`taxis_oro`):** Métricas agregadas por minuto (`metricas_minuto`), viajes enriquecidos con zonas de taxi (`new_york_taxi_trips.taxi_zone_geom`), métricas horarias y auditoría de calidad.
3. **Orquestación (`Cloud Workflows + Cloud Scheduler`):** Encendido/apagado automático del Flex Template de Dataflow, enriquecimiento geoespacial por lotes y controles automáticos de calidad.
4. **Visualización y Observabilidad:** Tablero en Looker Studio conectado a `taxis_oro`, 2 dashboards y 4 políticas de alerta en Cloud Monitoring, 2 SLOs (frescura `< 120s` al `99.0%` y latencia `< 60s` al `99.5%`), logs JSON estructurados y linaje de datos.

---

## 2. Estructura del Repositorio

```text
TFI-Cloud-Computing/
├── README.md                                  # Guía de despliegue y operación reproducible
├── scripts/
│   ├── muestreo.py                            # Muestreo inicial de 10 minutos sobre Pub/Sub
│   └── sample_dev_5000.jsonl                  # Dataset local de 5.000 eventos reales para pruebas
└── tfi/
    ├── beam/
    │   ├── Dockerfile                         # Imagen base para Dataflow Flex Template
    │   ├── metadata.json                      # Parámetros de entrada del Flex Template
    │   ├── pipeline.py                        # Pipeline Apache Beam (validación, DLQ, ventanas)
    │   ├── requirements.txt                   # Dependencias Python
    │   └── test_late_data.py                  # Prueba de eventos tardíos, watermarks y triggers
    ├── orquestacion/
    │   ├── start_pipeline.yaml                # Workflow: crea suscripción y lanza Dataflow
    │   ├── stop_pipeline.yaml                 # Workflow: cancela job y elimina suscripción
    │   ├── enriquecer_oro.yaml                # Workflow: ejecuta sp_enriquecer_oro() en BQ
    │   ├── reproceso.yaml                     # Workflow: reproceso idempotente por rango horario
    │   └── setup_scheduler.sh                 # Configuración de cron jobs en Cloud Scheduler
    ├── sql/
    │   ├── 01_crear_tablas.sql                # DDL Capa Plata, Oro (streaming) y Errores (DLQ)
    │   ├── 01_ddl_oro_batch.sql               # DDL tablas batch de Capa Oro y calidad
    │   ├── 02_sp_enriquecer_oro.sql           # Stored Procedure de cruce geoespacial NYC
    │   ├── 03_sp_reprocesar_oro.sql           # Stored Procedure de reproceso histórico
    │   ├── 04_vistas_looker.sql               # Vistas semánticas para Looker Studio
    │   └── 05_calidad_datos.sql               # 5 controles automáticos de calidad de datos
    ├── observabilidad/
    │   ├── dashboard_monitoring.json          # Tablero Nivel 1 (Pub/Sub, Dataflow, BigQuery)
    │   ├── dashboard_calidad_custom.json      # Tablero Nivel 2 (Contadores custom Beam y frescura)
    │   └── alertas_monitoring.json            # 4 políticas de alerta configuradas
    ├── scripts/
    │   ├── deploy.sh                          # Despliegue automatizado de recursos en GCP
    │   └── destroy_all.sh                     # Eliminación completa de recursos post-defensa
    └── docs/
        ├── adr.md                             # 5 Architecture Decision Records (ADR-001 a ADR-005)
        ├── contratos_datos.md                 # Esquemas, tipos de datos y particionamiento
        ├── diagramas.md                       # Diagramas fuente de arquitectura y linaje (Mermaid)
        └── postmortems.md                     # Análisis de las 3 pruebas de falla controladas