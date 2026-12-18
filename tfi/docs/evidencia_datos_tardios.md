# Evidencia de Watermarks, Allowed Lateness y Triggers (Consigna 3)

**Pipeline:** [tfi/beam/pipeline.py](../beam/pipeline.py) | **Prueba de simulación:** [tfi/beam/test_late_data.py](../beam/test_late_data.py)  
**Entorno verificado:** Cloud Build con imagen `apache/beam_python3.11_sdk:2.60.0` (Build ID: `470cbefe-2fbd-497a-967b-ff61737f9edf`) y corrida en vivo sobre `taxirides-realtime` (`taxis-streaming-d384dd2f`).

---

## 1. Configuración de Ventanas, Watermarks y Triggers en `pipeline.py`

| Rama del pipeline | Tipo de ventana | Trigger | Modo de acumulación | `allowed_lateness` | Comportamiento ante datos tardíos |
| :--- | :--- | :--- | :---: | :---: | :--- |
| **Capa Plata (`capa_plata`)** | `FixedWindows(60)` (solo `pickup`/`dropoff`) | `AfterWatermark(late=AfterCount(1))` | `DISCARDING` | `120 s` | Filtra el 99,48 % de `enroute` antes de agrupar y deduplica eventos tardíos de inicio/fin dentro de los 120 s. |
| **Oro Minuto (`oro_minuto`)** | `FixedWindows(60)` | `AfterWatermark(late=AfterAny(AfterCount(50), AfterProcessingTime(15)))` | `ACCUMULATING` | `120 s` | Emite cierre `ON_TIME` al superar el watermark; si llegan datos tardíos dentro de los 120 s, agrupa actualizaciones cada 50 viajes o 15 s, incrementa `mensajes_tardios` y emite log `VENTANA_MINUTO_ACTUALIZADA_POR_DATO_TARDIO`. |
| **Oro Viajes (`oro_viajes`)** | `Sessions(300)` por `ride_id` | `AfterWatermark(late=AfterAny(AfterCount(20), AfterProcessingTime(30)))` | `ACCUMULATING` | `120 s` | Consolida cada sesión en estado O(1) con `CombinePerKey(CombinadorResumenViaje)` hasta 5 min de inactividad + 120 s de tolerancia tardía. |

### Manejo idempotente de actualizaciones `LATE` en BigQuery
Como Dataflow escribe en BigQuery usando `STREAMING_INSERTS` + `WRITE_APPEND`, un disparo `LATE` en modo `ACCUMULATING` inserta una fila actualizada para la misma ventana o `ride_id`. Para evitar doble conteo:
* **Capa Oro Minuto:** Las vistas `vw_looker_ultimo_minuto` y `vw_looker_metricas_minuto` filtran con `QUALIFY ROW_NUMBER() OVER (PARTITION BY window_start ORDER BY ultima_actualizacion DESC) = 1`.
* **Capa Oro Viajes:** El procedimiento `taxis_oro.sp_enriquecer_oro()` consolida mediante `QUALIFY ROW_NUMBER() OVER (PARTITION BY ride_id ORDER BY fin_viaje DESC, tarifa_final DESC) = 1` y `MERGE` hacia `viajes_enriquecidos`.

---

## 2. Evidencia Ejecutada: Simulación Controlada de Datos Tardíos (`test_late_data.py`)

La prueba usa `TestStream` para simular tres eventos sobre la ventana `18:54:00 -> 18:55:00`:
1. **`viaje-1` (`$10.00`) a las `18:54:10`:** el watermark avanza a `18:55:05` → dispara cierre normal **`ON_TIME`** (`$10.00`).
2. **`viaje-2-tarde` (`$5.50`) a las `18:54:25` (llega cuando el reloj ya pasó `18:55:05`):** entra dentro del `allowed_lateness = 120s` → dispara pane **`LATE`**, recalcula el acumulado a **`$15.50`** y emite log JSON estructurado.
3. **`viaje-3-muy-tarde` (`$99.00`) a las `18:54:40` (llega cuando el watermark ya avanzó a `18:57:20`, superando los `120s`):** Beam descarta el evento silenciosamente; la ventana no vuelve a modificarse.

```text
Running pipeline with DirectRunner.
{"severity": "WARNING", "evento": "DATO_TARDIO_PROCESADO", "ventana": "18:54:00 - 18:55:00", "ingresos_recalculados": 15.5}
--- Iniciando simulacion de datos tardios ---
[VENTANA 18:54:00 -> 18:55:00] Disparo: ON_TIME (Cierre normal de ventana) | Total acumulado: $10.00
[VENTANA 18:54:00 -> 18:55:00] Disparo: LATE (Dato tardio dentro de allowed_lateness=120s) | Total acumulado: $15.50
```

---

## 3. Evidencia Ejecutada: Muestra Local y Stream Público en Vivo

* **Muestra local (`scripts/sample_dev_5000.jsonl` en Cloud Build `470cbefe`):**
```text
[LOCAL] Registros a DLQ: 0
[LOCAL] Registros a Plata (pickup/dropoff): 27
[LOCAL] Filas a Oro Viajes: 1710
[LOCAL] Filas a Oro Minuto: 1
```
* **Corrida en vivo sobre `taxirides-realtime` (`taxis-streaming-d384dd2f`, 17/12/2026):** procesó `1.655.316` mensajes válidos y **`24.821` eventos tardíos** medidos por el contador `custom.googleapis.com/dataflow/mensajes_tardios`, generando `5.124` registros en Plata, `9` ventanas en `metricas_minuto` y `5.313` sesiones cerradas en `resumen_viajes` (`5.267` con duración `> 0`, promedio `282,41 s` y tarifa `$13,54`).
