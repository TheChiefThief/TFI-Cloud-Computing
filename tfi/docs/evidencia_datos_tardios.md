# Evidencia de Watermarks, Allowed Lateness y Triggers (Consigna 3)

**Pipeline:** [tfi/beam/pipeline.py](../beam/pipeline.py) | **Prueba de simulación:** [tfi/beam/test_late_data.py](../beam/test_late_data.py)  
**Entorno verificado:** Cloud Build con imagen `apache/beam_python3.11_sdk:2.60.0` (Build ID: `d7442025-b86a-4dbb-8e9f-46c791033823`)

---

## 1. Configuración de Ventanas, Watermarks y Triggers en `pipeline.py`

| Rama del pipeline | Tipo de ventana | Trigger | Modo de acumulación | `allowed_lateness` | Comportamiento ante datos tardíos |
| :--- | :--- | :--- | :---: | :---: | :--- |
| **Deduplicación (`limpios`)** | `FixedWindows(30)` | `AfterWatermark(late=AfterCount(1))` | `DISCARDING` | `120 s` | Deja pasar cada evento tardío único dentro de los 120 s posteriores al watermark e incrementa el contador `mensajes_tardios` + emite log `MENSAJE_TARDIO_RECIBIDO`. |
| **Oro Minuto (`oro_minuto`)** | `FixedWindows(60)` | `AfterWatermark(late=AfterAny(AfterCount(50), AfterProcessingTime(15)))` | `ACCUMULATING` | `120 s` | Emite cierre `ON_TIME` cuando el watermark supera el fin del minuto; si llegan datos tardíos dentro de los 120 s, agrupa actualizaciones cada 50 eventos o 15 s y emite log `VENTANA_MINUTO_ACTUALIZADA_POR_DATO_TARDIO`. |
| **Oro Viajes (`oro_viajes`)** | `Sessions(300)` por `ride_id` | `AfterWatermark(late=AfterAny(AfterCount(20), AfterProcessingTime(30)))` | `ACCUMULATING` | `120 s` | Mantiene estado O(1) con `CombinePerKey(CombinadorResumenViaje)` hasta 5 min de inactividad + 120 s de tolerancia tardía. |

### Manejo idempotente de actualizaciones `LATE` en BigQuery
Como Dataflow escribe en BigQuery usando `STREAMING_INSERTS` + `WRITE_APPEND`, un disparo `LATE` en modo `ACCUMULATING` inserta una fila actualizada para la misma ventana o `ride_id`. Para evitar doble conteo:
* **Capa Oro Minuto:** Las vistas de consumo en Looker (`vw_looker_ultimo_minuto` y `vw_looker_metricas_minuto`) filtran con `QUALIFY ROW_NUMBER() OVER (PARTITION BY window_start ORDER BY ultima_actualizacion DESC) = 1`.
* **Capa Oro Viajes:** El procedimiento `taxis_oro.sp_enriquecer_oro()` consolida mediante `QUALIFY ROW_NUMBER() OVER (PARTITION BY ride_id ORDER BY fin_viaje DESC, tarifa_final DESC) = 1` y `MERGE` hacia `viajes_enriquecidos`.

---

## 2. Evidencia Ejecutada: Simulación Controlada de Datos Tardíos (`test_late_data.py`)

La prueba usa `TestStream` para simular tres eventos sobre la ventana `18:54:00 -> 18:55:00`:
1. **`viaje-1` (`$10.00`) a las `18:54:10`:** el watermark avanza a `18:55:05` → dispara cierre normal **`ON_TIME`** (`$10.00`).
2. **`viaje-2-tarde` (`$5.50`) a las `18:54:25` (llega cuando el reloj ya pasó `18:55:05`):** entra dentro del `allowed_lateness = 120s` → dispara pane **`LATE`**, recalcula el acumulado a **`$15.50`** y emite log JSON estructurado.
3. **`viaje-3-muy-tarde` (`$99.00`) a las `18:54:40` (llega cuando el watermark ya avanzó a `18:57:20`, superando los `120s`):** Beam descarta el evento silenciosamente; la ventana no vuelve a modificarse.

### Salida verificada en ejecución
```text
Running pipeline with DirectRunner.
{"severity": "WARNING", "evento": "DATO_TARDIO_PROCESADO", "ventana": "18:54:00 - 18:55:00", "ingresos_recalculados": 15.5}
--- Iniciando simulacion de datos tardios ---
[VENTANA 18:54:00 -> 18:55:00] Disparo: ON_TIME (Cierre normal de ventana) | Total acumulado: $10.00
[VENTANA 18:54:00 -> 18:55:00] Disparo: LATE (Dato tardio dentro de allowed_lateness=120s) | Total acumulado: $15.50
```

---

## 3. Evidencia Ejecutada: Pipeline Completo sobre Muestra Real (`sample_dev_5000.jsonl`)

Validación local end-to-end de `tfi/beam/pipeline.py --input_mode=local --local_file=/workspace/scripts/sample_dev_5000.jsonl` sobre 5.000 eventos reales capturados del tópico público:

```text
Missing pipeline option (runner). Executing pipeline using the default runner: DirectRunner.
Creating state cache with size 104857600
[LOCAL] Registros a DLQ: 0
[LOCAL] Registros a Plata (pickup/dropoff): 27
[LOCAL] Filas a Oro Viajes: 1710
[LOCAL] Filas a Oro Minuto: 1
```
