import json
import logging
from datetime import datetime, timezone
import apache_beam as beam
from apache_beam import pvalue
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions, StandardOptions
from apache_beam.transforms.trigger import AfterAny, AfterCount, AfterProcessingTime, AfterWatermark, AccumulationMode
from apache_beam.transforms.window import FixedWindows, GlobalWindows, Sessions, TimestampedValue
from apache_beam.utils.windowed_value import PaneInfoTiming

logging.basicConfig(level=logging.INFO, format="%(message)s")


def _parse_utc_timestamp(ts_raw):
    """Convierte un timestamp ISO-8601 (con o sin Z/zona) a datetime UTC."""
    ts_str = str(ts_raw).strip()
    if ts_str.endswith("Z"):
        ts_str = ts_str[:-1] + "+00:00"
    dt = datetime.fromisoformat(ts_str)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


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
        parser.add_argument(
            "--project_id",
            default="tfi-cloud-taxis-2026",
            help="ID del proyecto GCP destino en BigQuery.",
        )


class ValidarYParsearMensaje(beam.DoFn):
    """Parsea el JSON y separa los mensajes validos de los defectuosos (DLQ)."""

    OUTPUT_DLQ = "dlq"

    def __init__(self):
        self.contador_validos = Metrics.counter("pipeline_taxis", "mensajes_validos")
        self.contador_invalidos = Metrics.counter("pipeline_taxis", "mensajes_invalidos")

    def _crear_error(self, raw_payload, motivo, ride_id=None):
        self.contador_invalidos.inc()
        log_data = {
            "severity": "WARNING",
            "evento": "MENSAJE_RECHAZADO_DLQ",
            "motivo_rechazo": motivo,
        }
        if ride_id is not None:
            log_data["ride_id"] = str(ride_id)
        logging.warning(json.dumps(log_data))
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

        ride_id = dato.get("ride_id")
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
                yield self._crear_error(linea, f"CAMPO_FALTANTE_{campo.upper()}", ride_id=ride_id)
                return

        try:
            lat = float(dato["latitude"])
            lon = float(dato["longitude"])
            tarifa = float(dato["meter_reading"])
            incremento = float(dato["meter_increment"])
            pasajeros = int(dato["passenger_count"])
            status = str(dato["ride_status"])
            dt_evento = _parse_utc_timestamp(dato["timestamp"])
            dato["_unix_ts"] = dt_evento.timestamp()
        except (ValueError, TypeError):
            yield self._crear_error(linea, "TIPO_DATO_O_FECHA_INVALIDA", ride_id=ride_id)
            return

        if not (40.4 <= lat <= 41.0 and -74.3 <= lon <= -73.6):
            yield self._crear_error(linea, "COORDENADAS_FUERA_NYC", ride_id=ride_id)
            return

        if not (tarifa >= 0 and incremento >= 0):
            yield self._crear_error(linea, "TARIFA_NEGATIVA", ride_id=ride_id)
            return

        if not (1 <= pasajeros <= 8):
            yield self._crear_error(linea, "PASAJEROS_INVALIDOS", ride_id=ride_id)
            return

        if status not in ("pickup", "enroute", "dropoff"):
            yield self._crear_error(linea, "STATUS_DESCONOCIDO", ride_id=ride_id)
            return

        self.contador_validos.inc()
        yield dato


class AsignarEventTime(beam.DoFn):
    """Asigna la marca de tiempo real en la que ocurrio el evento."""

    def process(self, dato):
        unix_ts = dato.pop("_unix_ts")
        yield TimestampedValue(dato, unix_ts)


class CombinadorDeduplicacion(beam.CombineFn):
    """Retiene el primer mensaje por clave unica para Capa Plata."""

    def create_accumulator(self):
        return None

    def add_input(self, acc, dato):
        return dato if acc is None else acc

    def merge_accumulators(self, acumuladores):
        for acc in acumuladores:
            if acc is not None:
                return acc
        return None

    def extract_output(self, acc):
        return acc


def formatear_capa_plata(dato):
    """Prepara el registro con el esquema exacto de taxis_plata.eventos_viaje."""
    return {
        "ride_id": str(dato["ride_id"]),
        "ride_status": str(dato["ride_status"]),
        "event_timestamp": _parse_utc_timestamp(dato["timestamp"]).isoformat(),
        "latitude": float(dato["latitude"]),
        "longitude": float(dato["longitude"]),
        "meter_reading": float(dato["meter_reading"]),
        "passenger_count": int(dato["passenger_count"]),
        "processing_timestamp": datetime.now(timezone.utc).isoformat(),
    }


class CombinadorMinutoPorViaje(beam.CombineFn):
    """Deduplica y resume cada ride_id dentro de 1 minuto (~4k claves/min, sin dict global)."""

    def create_accumulator(self):
        return None

    def add_input(self, acc, dato):
        pt_key = (dato.get("point_idx"), str(dato["timestamp"]))
        pax = int(dato["passenger_count"])
        inc = float(dato["meter_increment"])
        if acc is None:
            return [pax, {pt_key: inc}, 0]
        if pt_key in acc[1]:
            acc[2] += 1
        else:
            acc[1][pt_key] = inc
            if pax > acc[0]:
                acc[0] = pax
        return acc

    def merge_accumulators(self, acumuladores):
        merged = None
        for acc in acumuladores:
            if acc is None:
                continue
            if merged is None:
                merged = [acc[0], dict(acc[1]), acc[2]]
                continue
            if acc[0] > merged[0]:
                merged[0] = acc[0]
            merged[2] += acc[2]
            for pt_key, inc in acc[1].items():
                if pt_key in merged[1]:
                    merged[2] += 1
                else:
                    merged[1][pt_key] = inc
        return merged

    def extract_output(self, acc):
        if acc is None:
            return None
        return (acc[0], sum(acc[1].values()), acc[2])


class EmitirResumenMinutoPorViaje(beam.DoFn):
    """Actualiza contadores de duplicados/tardios y emite metricas por ride_id en la ventana."""

    def __init__(self):
        self.contador_duplicados = Metrics.counter("pipeline_taxis", "mensajes_duplicados")
        self.contador_tardios = Metrics.counter("pipeline_taxis", "mensajes_tardios")

    def process(self, elemento, pane_info=beam.DoFn.PaneInfoParam):
        ride_id, resumen = elemento
        if resumen is None:
            return
        max_pax, ingresos_viaje, dups = resumen
        if dups > 0 and pane_info.timing != PaneInfoTiming.LATE:
            self.contador_duplicados.inc(dups)
        if pane_info.timing == PaneInfoTiming.LATE:
            self.contador_tardios.inc()
        yield (str(ride_id), max_pax, ingresos_viaje)


class CombinadorTotalesMinuto(beam.CombineFn):
    """Agrega viajes unicos por ride_id en ventana de 1 minuto (idempotente ante panes tardios)."""

    def create_accumulator(self):
        return {}

    def add_input(self, acc, item):
        ride_id, pax, inc = item
        if ride_id not in acc:
            acc[ride_id] = (pax, inc)
        else:
            prev_pax, prev_inc = acc[ride_id]
            acc[ride_id] = (max(prev_pax, pax), max(prev_inc, inc))
        return acc

    def merge_accumulators(self, acumuladores):
        merged = {}
        for acc in acumuladores:
            for ride_id, (pax, inc) in acc.items():
                if ride_id not in merged:
                    merged[ride_id] = (pax, inc)
                else:
                    prev_pax, prev_inc = merged[ride_id]
                    merged[ride_id] = (max(prev_pax, pax), max(prev_inc, inc))
        return merged

    def extract_output(self, acc):
        return {
            "viajes_en_curso": len(acc),
            "total_pasajeros": sum(v[0] for v in acc.values()),
            "ingresos_estimados": round(sum(v[1] for v in acc.values()), 4),
        }


class FormatearMetricasMinuto(beam.DoFn):
    """Agrega limites de ventana y emite log estructurado si el disparo fue por dato tardio."""

    def process(self, metricas, window=beam.DoFn.WindowParam, pane_info=beam.DoFn.PaneInfoParam):
        if pane_info.timing == PaneInfoTiming.LATE:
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


class CombinadorResumenViaje(beam.CombineFn):
    """Combina eventos de una sesion por ride_id en estado O(1) idempotente."""

    def create_accumulator(self):
        return None

    def add_input(self, acc, dato):
        ts = _parse_utc_timestamp(dato["timestamp"]).timestamp()
        lat = float(dato["latitude"])
        lon = float(dato["longitude"])
        tarifa = float(dato["meter_reading"])
        pax = int(dato["passenger_count"])

        if acc is None:
            return [ts, lat, lon, ts, lat, lon, tarifa, pax]

        if ts < acc[0]:
            acc[0], acc[1], acc[2] = ts, lat, lon
        if ts >= acc[3]:
            acc[3], acc[4], acc[5] = ts, lat, lon
        if tarifa > acc[6]:
            acc[6] = tarifa
        if pax > acc[7]:
            acc[7] = pax
        return acc

    def merge_accumulators(self, acumuladores):
        merged = None
        for acc in acumuladores:
            if acc is None:
                continue
            if merged is None:
                merged = list(acc)
                continue
            if acc[0] < merged[0]:
                merged[0], merged[1], merged[2] = acc[0], acc[1], acc[2]
            if acc[3] >= merged[3]:
                merged[3], merged[4], merged[5] = acc[3], acc[4], acc[5]
            if acc[6] > merged[6]:
                merged[6] = acc[6]
            if acc[7] > merged[7]:
                merged[7] = acc[7]
        return merged

    def extract_output(self, acc):
        return acc


class FormatearResumenViaje(beam.DoFn):
    """Convierte el acumulador compacto de sesion al esquema de taxis_oro.resumen_viajes."""

    def process(self, elemento):
        ride_id, acc = elemento
        if acc is None:
            return
        min_ts, lat_o, lon_o, max_ts, lat_d, lon_d, max_tarifa, max_pax = acc
        dt_inicio = datetime.fromtimestamp(min_ts, tz=timezone.utc)
        dt_fin = datetime.fromtimestamp(max_ts, tz=timezone.utc)
        duracion = max(0.0, max_ts - min_ts)

        yield {
            "ride_id": str(ride_id),
            "inicio_viaje": dt_inicio.isoformat(),
            "fin_viaje": dt_fin.isoformat(),
            "duracion_segundos": round(duracion, 2),
            "tarifa_final": round(max_tarifa, 2),
            "lat_origen": lat_o,
            "lon_origen": lon_o,
            "lat_destino": lat_d,
            "lon_destino": lon_d,
            "pasajeros": max_pax,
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
    options.view_as(SetupOptions).save_main_session = True
    taxis_opts = options.view_as(TaxisPipelineOptions)
    if taxis_opts.input_mode == "pubsub":
        options.view_as(StandardOptions).streaming = True

    project = taxis_opts.project_id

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

        # 3. Event Time directo (fan-out sin shuffle previo de 100% del trafico)
        con_event_time = (
            resultados.validos
            | "Asignar Event Time" >> beam.ParDo(AsignarEventTime())
        )

        # 4. Rama Plata: filtra pickup/dropoff PRIMERO (0.52% del trafico) y luego deduplica
        capa_plata = (
            con_event_time
            | "Plata: Filtrar pickup/dropoff" >> beam.Filter(lambda d: d["ride_status"] in ("pickup", "dropoff"))
            | "Plata: Ventana dedup 60s" >> beam.WindowInto(
                FixedWindows(60),
                trigger=AfterWatermark(late=AfterCount(1)),
                accumulation_mode=AccumulationMode.DISCARDING,
                allowed_lateness=120,
            )
            | "Plata: Clave unica" >> beam.Map(lambda d: ((d["ride_id"], d["ride_status"], str(d["timestamp"])), d))
            | "Plata: Deduplicar" >> beam.CombinePerKey(CombinadorDeduplicacion())
            | "Plata: Extraer unico" >> beam.FlatMap(lambda kv: [kv[1]] if kv[1] is not None else [])
            | "Plata: Ventana global" >> beam.WindowInto(GlobalWindows())
            | "Plata: Formatear esquema" >> beam.Map(formatear_capa_plata)
        )

        # 5. Rama Oro 1: deduplica y resume por ride_id dentro de 60s -> suma 3 escalares con fanout
        oro_minuto = (
            con_event_time
            | "Oro Minuto: Ventana 60s" >> beam.WindowInto(
                FixedWindows(60),
                trigger=AfterWatermark(late=AfterAny(AfterCount(50), AfterProcessingTime(15))),
                accumulation_mode=AccumulationMode.ACCUMULATING,
                allowed_lateness=120,
            )
            | "Oro Minuto: Clave ride_id" >> beam.Map(lambda d: (d["ride_id"], d))
            | "Oro Minuto: Resumir viaje" >> beam.CombinePerKey(CombinadorMinutoPorViaje())
            | "Oro Minuto: Emitir escalares" >> beam.ParDo(EmitirResumenMinutoPorViaje())
            | "Oro Minuto: Agregar" >> beam.CombineGlobally(CombinadorTotalesMinuto()).without_defaults().with_fanout(4)
            | "Oro Minuto: Formatear" >> beam.ParDo(FormatearMetricasMinuto())
        )

        # 6. Rama Oro 2: ventanas de sesion de 5 minutos por ride_id con estado O(1)
        oro_viajes = (
            con_event_time
            | "Oro Viajes: Sesion 300s" >> beam.WindowInto(
                Sessions(300),
                trigger=AfterWatermark(late=AfterAny(AfterCount(20), AfterProcessingTime(30))),
                accumulation_mode=AccumulationMode.ACCUMULATING,
                allowed_lateness=120,
            )
            | "Oro Viajes: Clave ride_id" >> beam.Map(lambda d: (d["ride_id"], d))
            | "Oro Viajes: Combinar sesion" >> beam.CombinePerKey(CombinadorResumenViaje())
            | "Oro Viajes: Formatear" >> beam.ParDo(FormatearResumenViaje())
        )

        # 7. Destino de salida segun modo
        if taxis_opts.input_mode == "pubsub":
            resultados.dlq | "BQ: Escribir DLQ" >> escribir_bigquery(f"{project}:taxis_errores.dlq_mensajes")
            capa_plata | "BQ: Escribir Plata" >> escribir_bigquery(f"{project}:taxis_plata.eventos_viaje")
            oro_minuto | "BQ: Escribir Oro Minuto" >> escribir_bigquery(f"{project}:taxis_oro.metricas_minuto")
            oro_viajes | "BQ: Escribir Oro Viajes" >> escribir_bigquery(f"{project}:taxis_oro.resumen_viajes")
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
