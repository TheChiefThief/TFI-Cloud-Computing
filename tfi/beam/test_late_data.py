import json
import logging
from datetime import datetime, timezone
import apache_beam as beam
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.runners.direct.direct_runner import BundleBasedDirectRunner
from apache_beam.testing.test_stream import TestStream
from apache_beam.transforms.trigger import AfterCount, AfterWatermark, AccumulationMode
from apache_beam.transforms.window import FixedWindows, TimestampedValue
from apache_beam.utils.windowed_value import PaneInfoTiming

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


if __name__ == "__main__":
    run_test()