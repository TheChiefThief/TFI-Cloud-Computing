import json
import logging
from datetime import datetime, timezone
import apache_beam as beam
from apache_beam import pvalue
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms.trigger import AfterCount, AfterWatermark, AccumulationMode
from apache_beam.transforms.window import FixedWindows, GlobalWindows, Sessions, TimestampedValue
from apache_beam.utils.windowed_value import PaneInfoTiming

logging.basicConfig(level=logging.INFO, format="%(message)s")


class TaxisPipelineOptions(PipelineOptions):
    """Parametros personalizados para alternar entre modo local y nube."""

    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            "--input_mode",
            default="local",
            choices=["local", "pubsub"],
            help="Origen de datos: 'local' (archivo JSONL) o 'pubsub' (streaming GCP).",
        )
        parser.add_argument(
            "--local_file",
            default="scripts/sample_dev_5000.jsonl",
            help="Ruta al archivo JSONL para desarrollo local.",
        )
        parser.add_argument(
            "--subscription",
            default="",
            help="Suscripcion de Pub/Sub (projects/PROYECTO/subscriptions/NOMBRE).",
        )


class ValidarYParsearMensaje(beam.DoFn):
    """Parsea el JSON y separa los mensajes validos de los defectuosos (DLQ)."""

    OUTPUT_DLQ = "dlq"

    def __init__(self):
        self.contador_validos = Metrics.counter("pipeline_taxis", "mensajes_validos")
        self.contador_invalidos = Metrics.counter("pipeline_taxis", "mensajes_invalidos")

    def _crear_error(self, raw_payload, motivo):
        self.contador_invalidos.inc()
        logging.warning(json.dumps({
            "severity": "WARNING",
            "evento": "MENSAJE_RECHAZADO_DLQ",
            "motivo_rechazo": motivo,
        }))
        registro_error = {
            "raw_payload": str(raw_payload),
            "motivo_rechazo": motivo,
            "fecha_ingesta": datetime.now(timezone.utc).isoformat(),
        }
        return pvalue.TaggedOutput(self.OUTPUT_DLQ, registro_error)

    def process(self, linea):
        try:
            dato = json.loads(linea)
            if not isinstance(dato, dict):
                yield self._crear_error(linea, "JSON_INVALIDO")
                return
        except Exception:
            yield self._crear_error(linea, "JSON_INVALIDO")
            return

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

        try:
            lat = float(dato["latitude"])
            lon = float(dato["longitude"])
            tarifa = float(dato["meter_reading"])
            incremento = float(dato["meter_increment"])
            pasajeros = int(dato["passenger_count"])
            status = str(dato["ride_status"])
            dt_evento = datetime.fromisoformat(str(dato["timestamp"]))
            dato["_unix_ts"] = dt_evento.timestamp()
        except (ValueError, TypeError):
            yield self._crear_error(linea, "TIPO_DATO_O_FECHA_INVALIDA")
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

        self.contador_validos.inc()
        yield dato


class AsignarEventTime(beam.DoFn):
    """Asigna la marca de tiempo real en la que ocurrio el evento."""

    def process(self, dato):
        unix_ts = dato.pop("_unix_ts")
        yield TimestampedValue(dato, unix_ts)


class EliminarDuplicados(beam.DoFn):
    """Elimina mensajes repetidos dentro de la ventana."""

    def __init__(self):
        self.contador_duplicados = Metrics.counter("pipeline_taxis", "mensajes_duplicados")

    def process(self, elemento):
        clave_unica, lista_mensajes = elemento
        mensajes = list(lista_mensajes)
        if not mensajes:
            return
        if len(mensajes) > 1:
            self.contador_duplicados.inc(len(mensajes) - 1)
        yield mensajes[0]


def formatear_capa_plata(dato):
    """Prepara el registro con el esquema exacto de taxis_plata.eventos_viaje."""
    return {
        "ride_id": str(dato["ride_id"]),
        "ride_status": str(dato["ride_status"]),
        "event_timestamp": datetime.fromisoformat(str(dato["timestamp"])).astimezone(timezone.utc).isoformat(),
        "latitude": float(dato["latitude"]),
        "longitude": float(dato["longitude"]),
        "meter_reading": float(dato["meter_reading"]),
        "passenger_count": int(dato["passenger_count"]),
        "processing_timestamp": datetime.now(timezone.utc).isoformat(),
    }


class CombinadorMetricasMinuto(beam.CombineFn):
    """Calcula viajes unicos, pasajeros e ingresos dentro de cada ventana de 1 minuto."""

    def create_accumulator(self):
        return {"rides_pax": {}, "ingresos": 0.0}

    def add_input(self, acc, dato):
        acc["rides_pax"][dato["ride_id"]] = int(dato["passenger_count"])
        acc["ingresos"] += float(dato["meter_increment"])
        return acc

    def merge_accumulators(self, acumuladores):
        merged = {"rides_pax": {}, "ingresos": 0.0}
        for acc in acumuladores:
            merged["rides_pax"].update(acc["rides_pax"])
            merged["ingresos"] += acc["ingresos"]
        return merged

    def extract_output(self, acc):
        return {
            "viajes_en_curso": len(acc["rides_pax"]),
            "total_pasajeros": sum(acc["rides_pax"].values()),
            "ingresos_estimados": round(acc["ingresos"], 4),
        }


class FormatearMetricasMinuto(beam.DoFn):
    """Agrega limites de ventana y registra metricas si el disparo fue por dato tardio."""

    def __init__(self):
        self.contador_tardios = Metrics.counter("pipeline_taxis", "mensajes_tardios")

    def process(self, metricas, window=beam.DoFn.WindowParam, pane_info=beam.DoFn.PaneInfoParam):
        if pane_info.timing == PaneInfoTiming.LATE:
            self.contador_tardios.inc()
            logging.warning(json.dumps({
                "severity": "WARNING",
                "evento": "VENTANA_MINUTO_ACTUALIZADA_POR_DATO_TARDIO",
                "window_start": window.start.to_utc_datetime().isoformat(),
                "window_end": window.end.to_utc_datetime().isoformat(),
            }))

        yield {
            "window_start": window.start.to_utc_datetime().isoformat(),
            "window_end": window.end.to_utc_datetime().isoformat(),
            "viajes_en_curso": metricas["viajes_en_curso"],
            "total_pasajeros": metricas["total_pasajeros"],
            "ingresos_estimados": metricas["ingresos_estimados"],
            "ultima_actualizacion": datetime.now(timezone.utc).isoformat(),
        }


class ConsolidarResumenViaje(beam.DoFn):
    """Consolida todos los puntos de una sesion de viaje en un unico resumen."""

    def process(self, elemento):
        ride_id, mensajes_iter = elemento
        mensajes = sorted(
            list(mensajes_iter),
            key=lambda m: datetime.fromisoformat(str(m["timestamp"])).timestamp(),
        )

        primero = mensajes[0]
        ultimo = mensajes[-1]

        dt_inicio = datetime.fromisoformat(str(primero["timestamp"])).astimezone(timezone.utc)
        dt_fin = datetime.fromisoformat(str(ultimo["timestamp"])).astimezone(timezone.utc)
        duracion = max(0.0, (dt_fin - dt_inicio).total_seconds())

        tarifa_final = max(float(m["meter_reading"]) for m in mensajes)
        pasajeros = max(int(m["passenger_count"]) for m in mensajes)

        yield {
            "ride_id": str(ride_id),
            "inicio_viaje": dt_inicio.isoformat(),
            "fin_viaje": dt_fin.isoformat(),
            "duracion_segundos": round(duracion, 2),
            "tarifa_final": round(tarifa_final, 2),
            "lat_origen": float(primero["latitude"]),
            "lon_origen": float(primero["longitude"]),
            "lat_destino": float(ultimo["latitude"]),
            "lon_destino": float(ultimo["longitude"]),
            "pasajeros": pasajeros,
        }


def escribir_bigquery(tabla):
    """Helper configurado para insercion en streaming hacia BigQuery."""
    return beam.io.WriteToBigQuery(
        table=tabla,
        method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
    )


def run():
    options = PipelineOptions()
    taxis_opts = options.view_as(TaxisPipelineOptions)
    if taxis_opts.input_mode == "pubsub":
        options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as pipeline:
        # 1. Lectura segun modo (local o Pub/Sub)
        if taxis_opts.input_mode == "pubsub":
            if not taxis_opts.subscription:
                raise ValueError("Debes indicar --subscription cuando --input_mode=pubsub")
            lineas_crudas = (
                pipeline
                | "Leer Pub/Sub" >> beam.io.ReadFromPubSub(subscription=taxis_opts.subscription)
                | "Decodificar UTF-8" >> beam.Map(lambda b: b.decode("utf-8"))
            )
        else:
            lineas_crudas = (
                pipeline
                | "Leer muestra local" >> beam.io.ReadFromText(taxis_opts.local_file)
            )

        # 2. Validacion y separacion de errores (DLQ)
        resultados = (
            lineas_crudas
            | "Parsear y Validar" >> beam.ParDo(ValidarYParsearMensaje()).with_outputs(
                ValidarYParsearMensaje.OUTPUT_DLQ, main="validos"
            )
        )

        # 3. Event Time y Deduplicacion (con tolerancia de 120s para datos tardios)
        limpios = (
            resultados.validos
            | "Asignar Event Time" >> beam.ParDo(AsignarEventTime())
            | "Ventana deduplicar" >> beam.WindowInto(
                FixedWindows(60),
                trigger=AfterWatermark(late=AfterCount(1)),
                accumulation_mode=AccumulationMode.DISCARDING,
                allowed_lateness=120,
            )
            | "Crear clave unica" >> beam.Map(
                lambda d: ((d["ride_id"], d.get("point_idx"), d["timestamp"]), d)
            )
            | "Agrupar por clave" >> beam.GroupByKey()
            | "Quedarse con unico" >> beam.ParDo(EliminarDuplicados())
        )

        # 4. Rama Plata (solo inicio y fin de viaje)
        capa_plata = (
            limpios
            | "Plata: Ventana global" >> beam.WindowInto(GlobalWindows())
            | "Plata: Filtrar pickup/dropoff" >> beam.Filter(lambda d: d["ride_status"] in ("pickup", "dropoff"))
            | "Plata: Formatear esquema" >> beam.Map(formatear_capa_plata)
        )

        # 5. Rama Oro 1 (ventanas fijas de 1 minuto con allowed_lateness=120s)
        oro_minuto = (
            limpios
            | "Oro Minuto: Ventana 60s" >> beam.WindowInto(
                FixedWindows(60),
                trigger=AfterWatermark(late=AfterCount(1)),
                accumulation_mode=AccumulationMode.ACCUMULATING,
                allowed_lateness=120,
            )
            | "Oro Minuto: Agregar" >> beam.CombineGlobally(CombinadorMetricasMinuto()).without_defaults()
            | "Oro Minuto: Formatear" >> beam.ParDo(FormatearMetricasMinuto())
        )

        # 6. Rama Oro 2 (ventanas de sesion de 5 minutos por ride_id)
        oro_viajes = (
            limpios
            | "Oro Viajes: Sesion 300s" >> beam.WindowInto(
                Sessions(300),
                trigger=AfterWatermark(late=AfterCount(1)),
                accumulation_mode=AccumulationMode.ACCUMULATING,
                allowed_lateness=120,
            )
            | "Oro Viajes: Clave ride_id" >> beam.Map(lambda d: (d["ride_id"], d))
            | "Oro Viajes: Agrupar" >> beam.GroupByKey()
            | "Oro Viajes: Consolidar" >> beam.ParDo(ConsolidarResumenViaje())
        )

        # 7. Destino de salida segun modo
        if taxis_opts.input_mode == "pubsub":
            resultados.dlq | "BQ: Escribir DLQ" >> escribir_bigquery("tfi-cloud-taxis-2026:taxis_errores.dlq_mensajes")
            capa_plata | "BQ: Escribir Plata" >> escribir_bigquery("tfi-cloud-taxis-2026:taxis_plata.eventos_viaje")
            oro_minuto | "BQ: Escribir Oro Minuto" >> escribir_bigquery("tfi-cloud-taxis-2026:taxis_oro.metricas_minuto")
            oro_viajes | "BQ: Escribir Oro Viajes" >> escribir_bigquery("tfi-cloud-taxis-2026:taxis_oro.resumen_viajes")
        else:
            (
                resultados.dlq
                | "Contar DLQ" >> beam.combiners.Count.Globally()
                | "Print DLQ" >> beam.Map(lambda c: print(f"[LOCAL] Registros a DLQ: {c}"))
            )
            (
                capa_plata
                | "Contar Plata" >> beam.combiners.Count.Globally()
                | "Print Plata" >> beam.Map(lambda c: print(f"[LOCAL] Registros a Plata (pickup/dropoff): {c}"))
            )
            (
                oro_minuto
                | "Oro Minuto Global" >> beam.WindowInto(GlobalWindows())
                | "Contar Oro Minuto" >> beam.combiners.Count.Globally()
                | "Print Oro Minuto" >> beam.Map(lambda c: print(f"[LOCAL] Filas a Oro Minuto: {c}"))
            )
            (
                oro_viajes
                | "Oro Viajes Global" >> beam.WindowInto(GlobalWindows())
                | "Contar Oro Viajes" >> beam.combiners.Count.Globally()
                | "Print Oro Viajes" >> beam.Map(lambda c: print(f"[LOCAL] Filas a Oro Viajes: {c}"))
            )


if __name__ == "__main__":
    run()