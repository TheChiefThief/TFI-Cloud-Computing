# Guía para el Informe Técnico y Defensa Oral (20 min)

**Proyecto:** `tfi-cloud-taxis-2026` — Pipeline ETL en Streaming sobre NYC Taxi Rides  
**Objetivo:** Facilitar el armado del informe final (máximo 20 páginas) y preparar una defensa oral sólida de 20 minutos con demo en vivo.

---

## 1. Mapa del Informe Técnico (Máx. 20 páginas)

| Sección del Informe | Pág. sugeridas | Fuente exacta en el Repositorio | Qué incluir / Capturas clave |
| :--- | :---: | :--- | :--- |
| **1. Portada y Resumen Ejecutivo** | 1 | [README.md](../../README.md) | Arquitectura Medallion, valor de negocio y síntesis de métricas reales (`~742 msg/s`, `-99,48 %` en Plata, `~$17 USD` usados de `300 USD`). |
| **2. Caracterización del Stream, Preguntas de Negocio y RNF** | 2–3 | [caracterizacion_y_requerimientos.md](caracterizacion_y_requerimientos.md), [resumen_muestra_10min.txt](../../scripts/resumen_muestra_10min.txt) | Tabla de perfilamiento (`445.089` msgs, `99,48 %` enroute, desorden temporal, `14` negativos), 3 preguntas de negocio y tabla de RNF cuantificados. |
| **3. Arquitectura End-to-End, Contratos y Linaje** | 3–4 | [diagramas.md](diagramas.md), [diagramas/arquitectura_pipeline.svg](diagramas/arquitectura_pipeline.svg), [diagramas/linaje_datos.svg](diagramas/linaje_datos.svg), [contratos_datos.md](contratos_datos.md), [linaje_datos.md](linaje_datos.md) | Diagramas SVG exportados, contratos DLQ/Plata/Oro y gobernanza con Dataplex. |
| **4. Procesamiento Streaming en Apache Beam / Dataflow** | 3–4 | [pipeline.py](../beam/pipeline.py), [test_late_data.py](../beam/test_late_data.py), [evidencia_datos_tardios.md](evidencia_datos_tardios.md) | Explicación de *event time*, `FixedWindows(60)`, `Sessions(300)`, `allowed_lateness=120s`, hallazgo de optimización fan-out e idempotencia en panes tardíos. |
| **5. Almacenamiento Medallion, SQL Geoespacial y Calidad** | 2–3 | [02_sp_enriquecer_oro.sql](../sql/02_sp_enriquecer_oro.sql), [03_sp_reprocesar_oro.sql](../sql/03_sp_reprocesar_oro.sql), [05_calidad_datos.sql](../sql/05_calidad_datos.sql) | Particionado/clustering, `ST_CONTAINS` con `taxi_zone_geom`, reproceso `+2h`, y tabla de resultados `R1..R6` (`0` anomalías). |
| **6. Orquestación Serverless y ADRs (incl. FinOps Activo)** | 2–3 | [adr.md](adr.md), [wf_finops_guard.yaml](../orquestacion/wf_finops_guard.yaml) | Tabla comparativa de 4 criterios (`Workflows` vs `Composer` vs `Dataform`), resumen `ADR-001..006` y arquitectura de `wf-taxis-finops-guard`. |
| **7. Observabilidad, Billing, Pruebas de Falla y Postmortems** | 2–3 | [postmortems.md](postmortems.md), `tfi/observabilidad/*.json`, [06_vista_billing.sql](../sql/06_vista_billing.sql) | Capturas de Cloud Monitoring (Nivel 1 y 2), 4 alertas + presupuesto, 2 SLOs, y tabla resumen de Postmortems 1–3 con MTTD/MTTR reales. |
| **8. Conclusiones, Operación en Vivo y Destrucción Segura** | 1 | [deploy.sh](../scripts/deploy.sh), [destroy_all.sh](../scripts/destroy_all.sh) | Resultados de la corrida continua (8–12 h), lecciones aprendidas y evidencia de limpieza/bajo costo. |

---

## 2. Guion de Defensa Oral (20 minutos en equipo)

* **Min 0–3 — Problema, Caracterización Empírica y Preguntas de Negocio (Integrante 1):**
  * Mostrar `resumen_muestra_10min.txt`: cómo medimos `741,77 msg/s` y descubrimos que el `99,48 %` eran eventos `enroute` y que existía desorden temporal y tarifas negativas.
  * Explicar las 3 preguntas de negocio (demanda por minuto, ingreso/duración por barrio NYC y tasa de rechazos DLQ) y los RNF cuantificados.
* **Min 3–7 — Streaming, Event Time, Datos Tardíos y Optimización Real (Integrante 2):**
  * Explicar la arquitectura en `pipeline.py`: por qué no guardamos `enroute` en Plata (`-99,48 %` en Streaming Inserts), cómo funciona el patrón DLQ con `TaggedOutput`, y qué aprendimos en vivo al eliminar el `CombinePerKey` previo de `1,21M` claves para hacer *fan-out* directo a 3 ramas + acumulador idempotente por `ride_id`.
* **Min 7–11 — Medallion en BigQuery, Geoespacial, Calidad y Linaje (Integrante 3):**
  * Mostrar `taxis_errores` / `taxis_plata` / `taxis_oro`: particionamiento, clustering, `ST_CONTAINS` con `taxi_zone_geom`, lookahead `+2h` en reproceso y las `6` reglas `R1..R6` de `sp_ejecutar_calidad()`.
* **Min 11–15 — Orquestación Serverless, Comparativa de Costos y Valor Agregado (Integrante 4):**
  * Defender la tabla comparativa (Consigna 5): por qué `Cloud Workflows + Scheduler` (~USD 0,10/mes) vence ampliamente a `Cloud Composer` (~USD 320–380/mes) y a `Dataform` (solo SQL) en nuestro escenario.
  * Presentar el **Valor Agregado (`wf-taxis-finops-guard`, `ADR-006`)**: cómo salva la restricción multirregión (`billing_export` en `us-central1` vs `taxis_oro` en `US`), calcula **USD / 1.000 viajes** y actúa como *Circuit Breaker* automático con `wf-taxis-stop`.
* **Min 15–18 — Observabilidad, SLOs y Lecciones de los 3 Postmortems:**
  * Recorrer los 2 tableros de Monitoring, las 4 alertas (destacando el ajuste de filtro por `dataset_id = "taxis_errores"`), los 2 SLOs (`120s` y `60s`) y la tabla comparativa de MTTD/MTTR de los 3 incidentes controlados (incluido el hallazgo de menor privilegio en el Postmortem #3).
* **Min 18–20 — Demo en Vivo + Cierre FinOps:**
  * Ejecutar el checklist rápido de demo abajo y responder preguntas.

---

## 3. Checklist de Demo en Vivo (2–3 minutos)

1. **Looker Studio:** Mostrar las vistas alimentadas (`vw_looker_metricas_minuto`, `vw_looker_viajes` con barrios de NYC, `vw_looker_dlq_resumen`, `vw_looker_calidad_auditoria` y `vw_looker_finops_salud` / `vw_looker_costos_hora`).
2. **Cloud Monitoring:** Mostrar los paneles históricos de la corrida de 8–12 h, las 4 políticas de alerta y los 2 SLOs (`Pipeline Streaming Taxis NYC`).
3. **Demo interactiva en 15s (Valor Agregado sin costo extra):** Ejecutar en Cloud Shell:
   ```bash
   gcloud workflows run wf-taxis-finops-guard --location=us-central1 \
     --data='{"max_daily_usd":0.001,"dry_run":true}'
   ```
   Mostrar la respuesta JSON en tiempo real (`ALERTA_DRY_RUN`, costo acumulado, crédito restante de USD 300 y USD por 1.000 viajes) y verificar la fila recién insertada en `taxis_oro.vw_looker_finops_salud`.
4. **Cierre limpio (`wf-taxis-stop` / `Cloud Scheduler` pausado):** Confirmar `0` recursos ociosos consumiendo créditos.

---

## 4. Top 10 Preguntas Posibles del Docente y Respuestas Clave

1. **¿Por qué no guardaron los mensajes `enroute` en Capa Plata si igual los procesan?**  
   Porque representan el **`99,48 %`** del tráfico (`~742 msg/s`). Guardarlos vía Streaming Inserts encarece BigQuery casi 200x sin aportar valor analítico fila a fila; en su lugar, los usamos en memoria en `oro_minuto` (`meter_increment`) y `oro_viajes` (`Sessions(300)`), y en Plata guardamos solo `pickup` y `dropoff`.
2. **¿Cómo garantizan que no se dupliquen los ingresos ante datos tardíos en modo `ACCUMULATING`?**  
   En dos niveles: (a) dentro de Beam, `CombinadorMinutoPorViaje` deduplica eventos por `(point_idx, timestamp)` y `CombinadorTotalesMinuto` indexa por `ride_id` para evitar doble suma en panes `LATE`; (b) en BigQuery, `vw_looker_metricas_minuto` aplica `QUALIFY ROW_NUMBER() OVER (PARTITION BY window_start ORDER BY ultima_actualizacion DESC) = 1`.
3. **¿Qué pasa si un evento llega más tarde que el `allowed_lateness` de 120s?**  
   Según las estadísticas de la muestra (p95 `0,110 s`, máx `5,326 s`), el 99,9 % entra muy por debajo de `120 s`. Si alguno superara los `120 s` tras el cierre de ventana, Beam lo descarta para proteger la memoria de estado (*state compaction*), garantizando el SLO de frescura.
4. **¿Por qué eligieron `CANCEL` y no `DRAIN` por defecto en `wf-taxis-stop`?**  
   Porque con ventanas de sesión de 5 minutos más `allowed_lateness`, `DRAIN` puede demorar varios minutos manteniendo VMs vivas; `CANCEL` combinado con la eliminación posterior de `taxis-streaming-sub` corta el gasto de forma determinística e inmediata (y el workflow soporta `mode: "DRAIN"` por parámetro).
5. **¿Por qué `billing_export` tiene su propia vista en `us-central1` y no dentro de `taxis_oro` (`US`)?**  
   Porque el dataset de facturación se exportó en `us-central1`, mientras que `taxis_oro` debe estar en `US` para poder hacer `JOIN` con el dataset público `bigquery-public-data.new_york_taxi_trips`. BigQuery no permite vistas o `JOIN` cross-region, por lo que `06_vista_billing.sql` vive en `us-central1` y `wf-taxis-finops-guard` integra ambas regiones vía API REST.
6. **¿Qué cuello de botella real encontraron en Dataflow y cómo lo resolvieron?**  
   En la primera prueba en vivo (`taxis-streaming-fc4e7354`), una deduplicación previa global con `CombinePerKey` generó `1,21 millones` de claves/timers antes de filtrar `pickup/dropoff`, saturando la RAM. Al pasar a *fan-out* directo (filtrar `0,52 %` primero para Plata y resumir por `ride_id` en Oro) con `2–4` workers `e2-standard-2` y Streaming Engine, procesamos `1,65M` mensajes con `0` errores y drenamos backlogs de `1,14M` a `~15.500 msg/s`.
7. **¿Por qué la alerta de DLQ no disparaba falsos positivos?**  
   Inicialmente monitoreaba `uploaded_row_count` sin filtrar el dataset; la corregimos para filtrar estrictamente `resource.labels.dataset_id = "taxis_errores"` (`> 50` filas en `60 s`). Lo validamos ante una ráfaga real de `317` mensajes inválidos (`234/min` en el pico).
8. **¿Qué hallazgo de seguridad detectaron en la Prueba de Falla #3 (IAM)?**  
   Que la cuenta de servicio por defecto (`-compute@developer`) tenía `roles/bigquery.admin`, por lo que quitar solo `bigquery.dataEditor` no bloqueaba la ejecución. Al revocar ambos falló en `0,60 s`, y quedó documentado como acción preventiva aplicar Principio de Menor Privilegio separando SAs dedicadas en producción.
9. **¿Cómo evitan truncar viajes que cruzan de una hora a otra durante el reproceso?**  
   En `03_sp_reprocesar_oro.sql`, la consulta lee eventos de Plata con `+2 horas` de *lookahead* (`fecha_fin + 2h`) y agrupa por `ride_id` usando `HAVING MIN(event_timestamp) BETWEEN fecha_inicio AND fecha_fin`, reconstruyendo viajes completos sin cortar ni duplicar.
10. **¿Qué aporta su Valor Agregado frente a una alerta común de presupuesto en Billing?**  
    Una alerta de presupuesto solo avisa por mail con demora y no sabe cuántos viajes procesaste. `wf-taxis-finops-guard` cruza costos reales con volumen de negocio (`USD / 1.000 viajes`), audita reglas fallidas de calidad y ejecuta un *Circuit Breaker* automático (`wf-taxis-stop`) si se excede el tope diario.
