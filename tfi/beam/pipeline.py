import json
from datetime import datetime, timezone
import apache_beam as beam
from apache_beam import pvalue
from apache_beam.metrics import Metrics


class ValidarYParsearMensaje(beam.DoFn):
    """Parsea el JSON y separa los mensajes válidos de los defectuosos (DLQ)."""

    OUTPUT_DLQ = "dlq"

    def __init__(self):
        # Contadores que Dataflow exportará a Cloud Monitoring (Consigna 7)
        self.contador_validos = Metrics.counter("pipeline_taxis", "mensajes_validos")
        self.contador_invalidos = Metrics.counter("pipeline_taxis", "mensajes_invalidos")

    def _crear_error(self, raw_payload, motivo):
        self.contador_invalidos.inc()
        registro_error = {
            "raw_payload": str(raw_payload),
            "motivo_rechazo": motivo,
            "fecha_ingesta": datetime.now(timezone.utc).isoformat(),
        }
        return pvalue.TaggedOutput(self.OUTPUT_DLQ, registro_error)

    def process(self, linea):
        # 1. Intentar convertir texto a JSON
        try:
            dato = json.loads(linea)
            if not isinstance(dato, dict):
                yield self._crear_error(linea, "JSON_INVALIDO")
                return
        except Exception:
            yield self._crear_error(linea, "JSON_INVALIDO")
            return

        # 2. Verificar que existan todos los campos obligatorios
        campos_obligatorios = [
            "ride_id",
            "timestamp",
            "ride_status",
            "latitude",
            "longitude",
            "meter_reading",
            "meter_increment",
            "passenger_count",
        ]
        for campo in campos_obligatorios:
            if campo not in dato or dato[campo] is None:
                yield self._crear_error(linea, f"CAMPO_FALTANTE_{campo.upper()}")
                return

        # 3. Validar reglas de negocio (tipos de datos y rangos)
        try:
            lat = float(dato["latitude"])
            lon = float(dato["longitude"])
            tarifa = float(dato["meter_reading"])
            incremento = float(dato["meter_increment"])
            pasajeros = int(dato["passenger_count"])
            status = str(dato["ride_status"])
        except (ValueError, TypeError):
            yield self._crear_error(linea, "TIPO_DATO_INVALIDO")
            return

        if not (40.4 <= lat <= 41.0 and -74.3 <= lon <= -73.6):
            yield self._crear_error(linea, "COORDENADAS_FUERA_NYC")
            return

        if tarifa < 0 or incremento < 0:
            yield self._crear_error(linea, "TARIFA_NEGATIVA")
            return

        if pasajeros <= 0:
            yield self._crear_error(linea, "PASAJEROS_INVALIDOS")
            return

        if status not in ("pickup", "enroute", "dropoff"):
            yield self._crear_error(linea, "STATUS_DESCONOCIDO")
            return

        # 4. Si pasó todas las pruebas, sale por la cinta principal
        self.contador_validos.inc()
        yield dato


def run():
    with beam.Pipeline() as pipeline:
        resultados = (
            pipeline
            | "Leer muestra local" >> beam.io.ReadFromText("scripts/sample_dev_5000.jsonl")
            | "Parsear y Validar" >> beam.ParDo(ValidarYParsearMensaje()).with_outputs(
                ValidarYParsearMensaje.OUTPUT_DLQ, main="validos"
            )
        )

        (
            resultados.validos
            | "Contar validos" >> beam.combiners.Count.Globally()
            | "Imprimir total validos" >> beam.Map(lambda total: print(f"[OK] Mensajes validos: {total}"))
        )

        (
            resultados.dlq
            | "Contar invalidos" >> beam.combiners.Count.Globally()
            | "Imprimir total invalidos" >> beam.Map(lambda total: print(f"[ERROR] Mensajes rechazados (DLQ): {total}"))
        )

        (
            resultados.dlq
            | "Tomar ejemplos de error" >> beam.combiners.Sample.FixedSizeGlobally(5)
            | "Desempaquetar errores" >> beam.FlatMap(lambda lista: lista)
            | "Imprimir ejemplo error" >> beam.Map(lambda err: print("[EJEMPLO DLQ]:", err))
        )


if __name__ == "__main__":
    run()