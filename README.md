# Pipeline ETL en Streaming con Observabilidad en Google Cloud — NYC Taxi Rides

**Universidad Tecnológica Nacional — Facultad Regional Tucumán (UTN-FRT)**  
**Carrera:** Ingeniería en Sistemas de Información  
**Cátedra:** Computación en la Nube — **Docente:** Dr. Pedro Bernabé Araujo  
**Proyecto GCP:** `tfi-cloud-taxis-2026` | **Región:** `us-central1` (BigQuery datos: `US` | `billing_export`: `us-central1`)

---

## 1. Descripción General y Arquitectura

Pipeline de procesamiento de datos en tiempo real que ingiere eventos continuos de viajes de taxi en Nueva York desde el tópico público de Pub/Sub (`projects/pubsub-public-data/topics/taxirides-realtime`), los valida, procesa con semántica *event-time* mediante **Apache Beam / Cloud Dataflow**, los persiste siguiendo una arquitectura **Medallion (Bronce/DLQ, Plata y Oro)** en **Cloud Storage** y **BigQuery**, automatiza su ciclo de vida con **Cloud Workflows + Cloud Scheduler**, incorpora un **Valor Agregado de FinOps Activo (`wf-taxis-finops-guard`)** y expone métricas de negocio, calidad y costos en **Looker Studio**, **Cloud Monitoring** (2 tableros, 4 alertas y 2 SLOs), **Cloud Logging** y **Dataplex**.

### Flujo de Datos
1. **Ingesta (`Pub/Sub`):** Suscripción Pull efímera (`taxis-streaming-sub`) creada únicamente durante las ventanas operativas (`~741,77 msg/s` medidos en tópico público).
2. **Procesamiento en Streaming (`Dataflow / Apache Beam`):**
   - Validación de esquema, coordenadas dentro de NYC (`lat 40.4..41.0`, `lon -74.3..-73.6`), pasajeros (`1..8`), tarifas/incrementos (`>= 0`) y estados válidos (`pickup`, `enroute`, `dropoff`).
   - **Dead-Letter Queue (`taxis_errores.dlq_mensajes`):** Aísla registros inválidos por `TaggedOutput` emitiendo logs JSON `MENSAJE_RECHAZADO_DLQ`.
   - **Semántica temporal:** `_unix_ts` del campo `timestamp`, fan-out directo a 3 ramas sin cuello de botella de estado previo, ventanas fijas (`FixedWindows(60)`) y sesiones (`Sessions(300)`) con `allowed_lateness = 120s`, acumuladores idempotentes ante panes tardíos y 4 contadores custom (`mensajes_validos`, `mensajes_invalidos`, `mensajes_duplicados`, `mensajes_tardios`).
   - **Capa Plata (`taxis_plata.eventos_viaje`):** Persiste únicamente eventos `pickup` y `dropoff` (**`-99,48 %` de volumen** respecto al stream total).
   - **Capa Oro (`taxis_oro`):** `metricas_minuto`, `resumen_viajes`, enriquecimiento geoespacial horario (`viajes_enriquecidos`, `metricas_hora` con `taxi_zone_geom`) y 6 controles automáticos de calidad (`auditoria_calidad`: `R1..R6`).
3. **Orquestación y Valor Agregado (`Cloud Workflows + Cloud Scheduler`):**
   - Ciclo de vida (`wf-taxis-start`, `wf-taxis-stop`), enriquecimiento horario (`wf-taxis-enriquecer`), reproceso histórico (`wf-taxis-reproceso`), contingencia (`wf-taxis-contingencia`) y **FinOps Activo (`wf-taxis-finops-guard`)** con cálculo de *Unit Economics* (USD / 1.000 viajes) y *Circuit Breaker* automático ante excesos diarios de gasto.

---

## 2. Matriz de Cumplimiento de la Rúbrica

| Consigna | Requerimiento | Artefactos de Respaldo |
| :---: | :--- | :--- |
| **1 y 2** | Caracterización empírica (`10 min`, `445.089` msgs), preguntas de negocio, RNF y contratos | `scripts/analizar_muestra.py`, `scripts/resumen_muestra_10min.txt`, `tfi/docs/caracterizacion_y_requerimientos.md`, `tfi/docs/contratos_datos.md`, `tfi/docs/diagramas/` |
| **3** | Pipeline Beam/Dataflow en Streaming, DLQ, ventanas, *allowed lateness* y test tardío | `tfi/beam/pipeline.py`, `tfi/beam/test_late_data.py`, `tfi/beam/Dockerfile`, `tfi/beam/metadata.json`, `tfi/docs/evidencia_datos_tardios.md` |
| **4** | Modelo Medallion, particionamiento/clustering, cruce GIS NYC, reproceso y Looker | `tfi/sql/01_crear_tablas.sql` .. `04_vistas_looker.sql`, `06_vista_billing.sql` |
| **5** | Orquestación automatizada, comparativa (4 criterios) y ADRs | `tfi/orquestacion/*.yaml`, `setup_scheduler.sh`, `tfi/docs/adr.md` (`ADR-001..006`) |
| **6** | Tableros Nivel 1 & 2 (Cloud Monitoring), 4 alertas, 2 SLOs y Billing Export | `tfi/observabilidad/*.json`, `tfi/sql/06_vista_billing.sql` |
| **7** | Linaje de datos y 6 controles automáticos de calidad (`R1..R6`) | `tfi/sql/05_calidad_datos.sql`, `tfi/docs/linaje_datos.md` |
| **8** | 3 pruebas controladas de falla + Postmortems con MTTD/MTTR reales | `tfi/docs/postmortems.md` |
| **Extra** | **Valor Agregado:** FinOps Activo (*Circuit Breaker* + *Unit Economics*) | `tfi/orquestacion/wf_finops_guard.yaml`, `tfi/sql/07_finops_guard.sql`, `ADR-006` |

---

## 3. Estructura del Repositorio

```text
TFI-Cloud-Computing/
├── README.md                                  # Guía principal, matriz de rúbrica y operación
├── scripts/
│   ├── muestreo.py                            # Captura inicial de muestra Pub/Sub (10 min)
│   ├── analizar_muestra.py                    # Perfilamiento estadístico de la muestra 10 min
│   ├── resumen_muestra_10min.txt              # Reporte empírico (445.089 msgs, 741,77 msg/s)
│   └── sample_dev_5000.jsonl                  # Muestra local de 5.000 eventos reales para dev/CI
└── tfi/
    ├── README.md                              # Guía técnica detallada por carpeta
    ├── beam/
    │   ├── Dockerfile                         # Imagen base Python 3.11 Flex Template
    │   ├── metadata.json                      # Parámetros de entrada del Flex Template
    │   ├── pipeline.py                        # Pipeline Apache Beam (DLQ, fan-out 3 ramas, sesiones)
    │   ├── requirements.txt                   # Dependencias Python (apache-beam[gcp])
    │   └── test_late_data.py                  # Tests unitarios: datos tardíos + idempotencia
    ├── orquestacion/
    │   ├── start_pipeline.yaml                # wf-taxis-start: suscripción + Dataflow 2–4 workers
    │   ├── stop_pipeline.yaml                 # wf-taxis-stop: CANCEL/DRAIN + borra suscripción
    │   ├── enriquecer_oro.yaml                # wf-taxis-enriquecer: sp_enriquecer_oro() horario
    │   ├── reproceso.yaml                     # wf-taxis-reproceso: recálculo histórico idempotente
    │   ├── wf-taxis-contingencia.yaml         # wf-taxis-contingencia: generador sintético respaldo
    │   ├── wf_finops_guard.yaml               # wf-taxis-finops-guard: Valor Agregado FinOps activo
    │   ├── taxi_schema.json                   # Esquema para publicación de contingencia
    │   └── setup_scheduler.sh                 # Cron jobs en Cloud Scheduler (pausados por defecto)
    ├── sql/
    │   ├── 01_crear_tablas.sql                # DDL schemas y tablas streaming (errores/plata/oro)
    │   ├── 01_ddl_oro_batch.sql               # DDL tablas batch (viajes_enriquecidos, calidad)
    │   ├── 02_sp_enriquecer_oro.sql           # Cruce geoespacial NYC (ST_CONTAINS) + calidad
    │   ├── 03_sp_reprocesar_oro.sql           # Reproceso horario con lookahead +2h
    │   ├── 04_vistas_looker.sql               # 6 vistas semánticas vw_looker_* en US
    │   ├── 05_calidad_datos.sql               # sp_ejecutar_calidad() con 6 reglas (R1..R6)
    │   ├── 06_vista_billing.sql               # vw_looker_costos_hora en billing_export (us-central1)
    │   └── 07_finops_guard.sql                # Tabla y vista vw_looker_finops_salud (Valor Agregado)
    ├── observabilidad/
    │   ├── dashboard_monitoring.json          # Tablero Nivel 1 (9 paneles: Pub/Sub, DF, BQ)
    │   ├── dashboard_calidad_custom.json      # Tablero Nivel 2 (Beam custom, DLQ, watermark, Oro)
    │   ├── alertas_monitoring.json            # Exportación de las 4 políticas de alerta
    │   └── slos_monitoring.json               # Servicio y 2 SLOs (frescura <=120s, latencia <=60s)
    ├── scripts/
    │   ├── deploy.sh                          # Despliegue completo desde cero en GCP
    │   └── destroy_all.sh                     # Eliminación total de recursos post-defensa
    └── docs/
        ├── adr.md                             # 6 Architecture Decision Records (ADR-001..006)
        ├── caracterizacion_y_requerimientos.md# Preguntas de negocio, RNF y estadísticas reales
        ├── contratos_datos.md                 # Esquemas, reglas de validación y particionamiento
        ├── diagramas.md                       # Documentación de arquitectura y linaje
        ├── diagramas/                         # Fuentes .mmd y exportaciones .svg de arquitectura/linaje
        ├── evidencia_datos_tardios.md         # Evidencia local y en vivo de datos tardíos
        ├── guia_defensa_e_informe.md          # Guion de defensa (20m), demo y mapa del informe
        ├── linaje_datos.md                    # Gobernanza, catálogo Dataplex y trazabilidad
        └── postmortems.md                     # 3 incidentes controlados con MTTD y MTTR reales
```

---

## 4. Guía Rápida de Despliegue y Operación Reproducible

### Despliegue desde cero (Bash / Cloud Shell)
```bash
export PROJECT_ID="tfi-cloud-taxis-2026"
export REGION="us-central1"
bash tfi/scripts/deploy.sh
```

### Pruebas unitarias y locales sin costo GCP
```bash
# Prueba de ventanas, watermarks, allowed_lateness e idempotencia en oro_minuto
python tfi/beam/test_late_data.py

# Prueba end-to-end local del pipeline sobre 5.000 mensajes reales
python tfi/beam/pipeline.py --input_mode=local --local_file=scripts/sample_dev_5000.jsonl
```

### Operación controlada en GCP
```bash
# 1. Iniciar pipeline streaming (crea taxis-streaming-sub y lanza Dataflow 2–4 workers)
gcloud workflows run wf-taxis-start --location=us-central1 --data='{}'

# 2. Enriquecer Capa Oro manualmente y correr reglas de calidad R1..R6
gcloud workflows run wf-taxis-enriquecer --location=us-central1 --data='{}'

# 3. Evaluar FinOps Activo (dry_run=true para simular brecha sin apagar nada)
gcloud workflows run wf-taxis-finops-guard --location=us-central1 \
  --data='{"max_daily_usd":15.0,"dry_run":true}'

# 4. Detener pipeline y borrar suscripción Pub/Sub para cortar costos
gcloud workflows run wf-taxis-stop --location=us-central1 --data='{"mode":"CANCEL"}'
```

### Limpieza completa post-defensa
```bash
bash tfi/scripts/destroy_all.sh --confirm
```
