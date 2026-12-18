import json
import logging
import os
import sys
from datetime import datetime, timezone
import apache_beam as beam
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.runners.direct.direct_runner import BundleBasedDirectRunner
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that, equal_to
from apache_beam.transforms.trigger import AfterAny, AfterCount, AfterProcessingTime, AfterWatermark, AccumulationMode
from apache_beam.transforms.window import FixedWindows, TimestampedValue
from apache_beam.utils.windowed_value import PaneInfoTiming

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pipeline import CombinadorMinutoPorViaje, CombinadorTotalesMinuto, EmitirResumenMinutoPorViaje

logging.basicConfig(level=logging.INFO, format="%(message)s")


class EvaluarDisparoVentana(beam.DoFn):
    """Muestra si la ventana se emitio a tiempo (ON_TIME) o por un dato tardio (LATE)."""

    def __init__(self):
        self.contador_tardios = Metrics.counter("pipeline_taxis", "mensajes_tardios")

    def process(self, total_ingresos, window=beam.DoFn.WindowParam, pane_info=beam.DoFn.PaneInfoParam):
        inicio = window.start.to_utc_datetime().strftime("%H:%M:%S")
        fin = window.end.to_utc_datetime().strftime("%H:%M:%S")

        if pane_info.timing == PaneInfoTiming.ON_TIME:
            estado = "ON_TIME (Cierre normal de ventana)"
        elif pane_info.timing == PaneInfoTiming.LATE:
            estado = "LATE (Dato tardio dentro de allowed_lateness=120s)"
            self.contador_tardios.inc()
            logging.warning(json.dumps({
                "severity": "WARNING",
                "evento": "DATO_TARDIO_PROCESADO",
                "ventana": f"{inicio} - {fin}",
                "ingresos_recalculados": total_ingresos
            }))
        else:
            estado = str(pane_info.timing)

        print(f"[VENTANA {inicio} -> {fin}] Disparo: {estado} | Total acumulado: ${total_ingresos:.2f}")
        yield total_ingresos


def run_test():
    print("--- Iniciando simulacion de datos tardios ---")
    t0 = int(datetime(2026, 12, 8, 18, 54, 0, tzinfo=timezone.utc).timestamp())

    flujo_simulado = (
        TestStream()
        .advance_watermark_to(t0)
        # 1. Viaje normal a las 18:54:10 ($10.00)
        .add_elements([TimestampedValue({"ride_id": "viaje-1", "monto": 10.00}, t0 + 10)])
        # 2. Reloj avanza a 18:55:05 -> Cierra ventana 18:54 (ON_TIME)
        .advance_watermark_to(t0 + 65)
        # 3. Viaje retrasado de las 18:54:25 ($5.50) -> Entra dentro de los 120s extra (LATE)
        .add_elements([TimestampedValue({"ride_id": "viaje-2-tarde", "monto": 5.50}, t0 + 25)])
        # 4. Reloj avanza a 18:57:20 -> Supera los 120s de tolerancia
        .advance_watermark_to(t0 + 200)
        # 5. Viaje de las 18:54:40 ($99.00) -> Muy tarde, Beam lo descarta
        .add_elements([TimestampedValue({"ride_id": "viaje-3-muy-tarde", "monto": 99.00}, t0 + 40)])
        .advance_watermark_to_infinity()
    )

    options = PipelineOptions(["--streaming"])
    with beam.Pipeline(runner=BundleBasedDirectRunner(), options=options) as pipeline:
        (
            pipeline
            | "Simular stream" >> flujo_simulado
            | "Ventana 60s con tolerancia 120s" >> beam.WindowInto(
                FixedWindows(60),
                trigger=AfterWatermark(late=AfterCount(1)),
                accumulation_mode=AccumulationMode.ACCUMULATING,
                allowed_lateness=120,
            )
            | "Extraer monto" >> beam.Map(lambda d: d["monto"])
            | "Sumar ingresos" >> beam.CombineGlobally(sum).without_defaults()
            | "Evaluar disparo" >> beam.ParDo(EvaluarDisparoVentana())
        )


def test_combinador_totales_minuto_idempotente():
    """Verifica que los panes tardios en oro_minuto no dupliquen viajes ni pasajeros."""
    print("\n--- Verificando idempotencia de oro_minuto ante panes tardios ---")
    t0 = int(datetime(2026, 12, 8, 18, 54, 0, tzinfo=timezone.utc).timestamp())

    def _ev(ride_id, pt, ts_offset, pax, inc):
        ts_iso = datetime.fromtimestamp(t0 + ts_offset, tz=timezone.utc).isoformat()
        return TimestampedValue(
            {"ride_id": ride_id, "point_idx": pt, "timestamp": ts_iso, "passenger_count": pax, "meter_increment": inc},
            t0 + ts_offset,
        )

    flujo = (
        TestStream()
        .advance_watermark_to(t0)
        .add_elements([_ev("ride-1", 1, 10, 2, 10.0)])
        .advance_watermark_to(t0 + 65)
        .add_elements([_ev("ride-1", 2, 20, 2, 5.5), _ev("ride-2", 1, 30, 1, 5.0)])
        .advance_watermark_to(t0 + 200)
        .advance_watermark_to_infinity()
    )

    options = PipelineOptions(["--streaming"])
    with beam.Pipeline(runner=BundleBasedDirectRunner(), options=options) as pipeline:
        salida = (
            pipeline
            | "Stream oro_minuto" >> flujo
            | "Ventana 60s oro_minuto" >> beam.WindowInto(
                FixedWindows(60),
                trigger=AfterWatermark(late=AfterAny(AfterCount(1), AfterProcessingTime(15))),
                accumulation_mode=AccumulationMode.ACCUMULATING,
                allowed_lateness=120,
            )
            | "Clave ride_id" >> beam.Map(lambda d: (d["ride_id"], d))
            | "Resumir viaje" >> beam.CombinePerKey(CombinadorMinutoPorViaje())
            | "Emitir resumen" >> beam.ParDo(EmitirResumenMinutoPorViaje())
            | "Agregar totales" >> beam.CombineGlobally(CombinadorTotalesMinuto()).without_defaults()
        )
        salida | "Imprimir resultado" >> beam.Map(lambda r: print(f"[ORO_MINUTO] {r}"))
        assert_that(
            salida,
            equal_to([
                {"viajes_en_curso": 1, "total_pasajeros": 2, "ingresos_estimados": 10.0},
                {"viajes_en_curso": 2, "total_pasajeros": 3, "ingresos_estimados": 20.5},
            ]),
        )

    print("[OK] Pane tardio idempotente verificado sin doble conteo.")


if __name__ == "__main__":
    run_test()
    test_combinador_totales_minuto_idempotente()