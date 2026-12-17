# Caracterización de la Fuente y Requerimientos (Consigna 1)

**Proyecto:** `tfi-cloud-taxis-2026` | **Fuente pública:** `projects/pubsub-public-data/topics/taxirides-realtime`  
**Script de muestreo:** [scripts/muestreo.py](../../scripts/muestreo.py) | **Script de análisis:** [scripts/analizar_muestra.py](../../scripts/analizar_muestra.py) | **Resumen generado:** [scripts/resumen_muestra_10min.txt](../../scripts/resumen_muestra_10min.txt)

---

## 1. Caracterización de la Muestra de 10 Minutos

La muestra fue capturada mediante una suscripción efímera el **8 de diciembre de 2026** entre las `18:54:24 UTC` y las `19:04:28 UTC` (`13:54` a `14:04` hora de Nueva York) y persistida en la capa Bronce (`gs://tfi-cloud-taxis-2026-tfi-taxis/bronce/muestra_10min_completa.jsonl`).

### 1.1. Volumen y Tasa Medida
| Métrica | Valor medido | Observación |
| :--- | :---: | :--- |
| **Ventana de publicación (`_publish_time`)** | `600,04 s` (10 min) | `2026-12-08 18:54:24.914Z` → `19:04:24.956Z` |
| **Ventana de lectura (`_pull_time`)** | `593,55 s` | `2026-12-08 18:54:35.008Z` → `19:04:28.560Z` |
| **Total de mensajes capturados** | **445.089** | 100 % JSON válido (`0` errores de parseo) |
| **Viajes únicos (`ride_id`)** | **4.504** | Promedio ~98,8 eventos/viaje en la ventana |
| **Tasa promedio de mensajes** | **741,77 msg/s** (por publicación) / **749,87 msg/s** (por pull) | Puede escalar a 2.000–2.500 msg/s en horas pico |
| **Volumen del payload original (sin metadatos)** | **110,75 MiB** (`116.126.961 B`) | Tasa promedio: **191,06 KB/s** (`0,187 MiB/s`) |
| **Volumen JSONL con metadatos de ingesta** | **162,11 MiB** (`169.980.028 B`) | Incluye `_publish_time` y `_pull_time` (`279,67 KB/s`) |

### 1.2. Esquema Observado del Tópico
Todos los registros presentaron los 9 campos base esperados del tópico sin valores nulos (`faltantes/null = 0`):

| Campo | Tipo observado | Ejemplo real | Descripción |
| :--- | :---: | :--- | :--- |
| `ride_id` | `str` | `"99780dcd-cd37-453c-bf14-de4f6dbbe2e4"` | Identificador UUID único del viaje |
| `point_idx` | `int` | `105` | Índice secuencial del punto de telemetría del viaje |
| `latitude` | `float` | `40.76444` | Latitud GPS del vehículo |
| `longitude` | `float` / `int` | `-73.99197` | Longitud GPS del vehículo |
| `timestamp` | `str` | `"2026-12-08T13:54:29.39562-05:00"` | Marca de tiempo original del evento (*event time*, zona `-05:00`) |
| `meter_reading` | `float` / `int` | `4.0281816` | Lectura acumulada del taxímetro en USD |
| `meter_increment` | `float` / `int` | `0.038363636` | Incremento tarifario del evento en USD |
| `ride_status` | `str` | `"enroute"` | Estado del viaje (`pickup`, `enroute` o `dropoff`) |
| `passenger_count` | `int` | `1` | Cantidad de pasajeros declarados |

### 1.3. Distribución por `ride_status`
| Estado | Cantidad | Porcentaje | Destino en Arquitectura Medallion |
| :--- | :---: | :---: | :--- |
| `enroute` | **442.760** | **99,48 %** | Solo se usa en streaming para agregados de Oro (`metricas_minuto` y `resumen_viajes`); **no** se guarda crudo en Plata |
| `pickup` | **1.439** | **0,32 %** | Persistido en `taxis_plata.eventos_viaje` y usado en Oro |
| `dropoff` | **890** | **0,20 %** | Persistido en `taxis_plata.eventos_viaje` y usado en Oro |
| **Total Plata (`pickup + dropoff`)** | **2.329** | **0,52 %** | **Reducción de volumen en BigQuery Plata: 99,48 %** |

### 1.4. Retraso entre Hora del Evento y Hora de Publicación (`_publish_time - timestamp`)
* **Muestras evaluadas:** 445.089
* **Mínimo:** `0,002 s` | **Mediana (`p50`):** `0,005 s` | **Media:** `0,022 s`
* **Percentil 95 (`p95`):** `0,110 s` | **Percentil 99 (`p99`):** `0,315 s` | **Máximo:** `5,326 s`
* **Retrasos > 5 s:** `9` eventos | **Retrasos > 60 s:** `0` eventos | **Retrasos < 0 s:** `0`

### 1.5. Anomalías Identificadas y Mitigación
| Anomalía analizada | Resultado en muestra 10 min | Observación adicional en corridas en vivo | Cómo la resuelve el pipeline |
| :--- | :---: | :--- | :--- |
| **Eventos desordenados (global)** | **322.886** (72,54 %) | Llegan eventos de distintos viajes intercalados fuera de orden cronológico | Uso estricto de *event time* (`AsignarEventTime`), *watermarks* y `allowed_lateness = 120s` |
| **Eventos desordenados (por `ride_id`)** | **110.540** (24,84 %) | Un mismo viaje recibe puntos con `timestamp` anterior al máximo ya visto | Ventanas de sesión por `ride_id` ordenadas por `timestamp` en `ConsolidarResumenViaje` |
| **Tarifa / incremento negativo** | **14** (`meter_reading < 0` y `meter_increment < 0`) | También aparecen en corridas prolongadas del tópico público | Validación en `ValidarYParsearMensaje` → desvío a DLQ (`TARIFA_NEGATIVA`) |
| **Coordenadas fuera de NYC / Pasajeros inválidos** | `0` en esta muestra | Sí aparecen en corridas más largas (`COORDENADAS_FUERA_NYC` y `PASAJEROS_INVALIDOS` en `taxis_errores.dlq_mensajes`) | Desvío a `taxis_errores.dlq_mensajes` sin detener el streaming (`TaggedOutput`) |
| **Duplicados exactos** | `0` en esta muestra | Posibles ante reintentos de entrega *at-least-once* de Pub/Sub | Deduplicación por clave `(ride_id, point_idx, timestamp)` en ventana de 60 s |

---

## 2. Tres Preguntas de Negocio en Tiempo Real

1. **Demanda operativa en vivo:** ¿Cuántos viajes están en curso y cuántos pasajeros activos hay en Nueva York durante el último minuto, y cómo evoluciona esa demanda hora a hora?
2. **Ingresos estimados en tiempo real:** ¿Cuál es el ingreso estimado por minuto (`metricas_minuto`) y el ingreso acumulado por hora (`metricas_hora`) del servicio de taxis?
3. **Desempeño geográfico por zona:** ¿Qué barrios y zonas de Nueva York concentran mayor volumen de viajes, mayor tarifa promedio y mayor duración promedio (`viajes_enriquecidos`)?

---

## 3. Requerimientos No Funcionales (RNF) Cuantificados

| Requerimiento | Métrica / Umbral cuantificado | Mecanismo de cumplimiento y verificación |
| :--- | :--- | :--- |
| **Latencia de punta a punta** | `<= 60 s` en procesamiento Dataflow (`p95`) | SLO 2 en Cloud Monitoring: `99,5 %` de ventanas de 1 min con `system_lag <= 60 s` |
| **Frescura del tablero (Looker Studio)** | `<= 120 s` desde evento hasta disponibilidad en Oro | Ventanas de 60 s + `allowed_lateness = 120 s`; SLO 1: `99,0 %` con `data_watermark_age <= 120 s`; refresco cada 1 min + indicador de hora del último dato |
| **Retención por capa** | **Bronce (GCS):** 30 días (muestra/respaldo)<br>**DLQ (`taxis_errores`):** 30 días<br>**Plata (`taxis_plata`):** 30 días (partición diaria)<br>**Oro (`taxis_oro`):** 90 días (partición diaria) | Políticas de retención / partición por `DATE(...)` en BigQuery y ciclo de vida en bucket GCS |
| **Disponibilidad operativa** | `>= 99,0 %` dentro de cada ventana planificada | Suscripción Pub/Sub con retención de 7 días ante caídas del worker + DLQ aislada + reintentos automáticos |
| **Costo máximo por hora de operación** | `<= USD 2,50 / hora` (dentro de margen educativo USD 300) | Workers acotados (`e2-standard-2`, máx. 4) + Streaming Engine + apagado automático por Workflows/Scheduler + alerta de presupuesto + vista de `billing_export` |
