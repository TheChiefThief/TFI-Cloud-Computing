import json
from datetime import datetime, timezone
import apache_beam as beam
from apache_beam import pvalue
from apache_beam.metrics import Metrics


class ValidarYParsearMensaje(beam.DoFn):
    """Parsea el JSON y separa los mensajes validos de los defectuosos (DLQ)."""

    OUTPUT_DLQ = "dlq"

    def __init__(self):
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
        yield beam.window.TimestampedValue(dato, unix_ts)


class EliminarDuplicados(beam.DoFn):
    """Elimina mensajes repetidos dentro de la ventana."""

    def __init__(self):
        self.contador_duplicados = Metrics.counter("pipeline_taxis", "mensajes_duplicados")

    def process(self, elemento):
        clave_unica, lista_mensajes = elemento
        mensajes = list(lista_mensajes)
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
    """Agrega los limites de inicio/fin de la ventana al resumen por minuto."""

    def process(self, metricas, window=beam.DoFn.WindowParam):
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


def run():
    with beam.Pipeline() as pipeline:
        resultados = (
            pipeline
            | "Leer muestra local" >> beam.io.ReadFromText("scripts/sample_dev_5000.jsonl")
            | "Parsear y Validar" >> beam.ParDo(ValidarYParsearMensaje()).with_outputs(
                ValidarYParsearMensaje.OUTPUT_DLQ, main="validos"
            )
        )

        limpios = (
            resultados.validos
            | "Asignar Event Time" >> beam.ParDo(AsignarEventTime())
            | "Ventana para deduplicar" >> beam.WindowInto(beam.window.FixedWindows(60))
            | "Crear clave unica" >> beam.Map(
                lambda d: ((d["ride_id"], d.get("point_idx"), d["timestamp"]), d)
            )
            | "Agrupar por clave" >> beam.GroupByKey()
            | "Quedarse con unico" >> beam.ParDo(EliminarDuplicados())
        )

        # RAMA 1: CAPA PLATA (solo pickup y dropoff)
        capa_plata = (
            limpios
            | "Plata: Ventana global" >> beam.WindowInto(beam.window.GlobalWindows())
            | "Plata: Filtrar inicio y fin" >> beam.Filter(lambda d: d["ride_status"] in ("pickup", "dropoff"))
            | "Plata: Formatear esquema" >> beam.Map(formatear_capa_plata)
        )

        # RAMA 2: CAPA ORO 1 (metricas en ventanas fijas de 1 minuto)
        oro_minuto = (
            limpios
            | "Oro Minuto: Ventana fija 60s" >> beam.WindowInto(beam.window.FixedWindows(60))
            | "Oro Minuto: Agregar metricas" >> beam.CombineGlobally(CombinadorMetricasMinuto()).without_defaults()
            | "Oro Minuto: Formatear salida" >> beam.ParDo(FormatearMetricasMinuto())
        )

        # RAMA 3: CAPA ORO 2 (resumen por viaje con ventanas de sesion de 5 min)
        oro_viajes = (
            limpios
            | "Oro Viajes: Ventana sesion 300s" >> beam.WindowInto(beam.window.Sessions(300))
            | "Oro Viajes: Clave por ride_id" >> beam.Map(lambda d: (d["ride_id"], d))
            | "Oro Viajes: Agrupar sesion" >> beam.GroupByKey()
            | "Oro Viajes: Consolidar viaje" >> beam.ParDo(ConsolidarResumenViaje())
        )

        # Imprimimos 2 muestras de cada tabla para verificar los esquemas
        (
            capa_plata
            | "Muestra Plata" >> beam.combiners.Sample.FixedSizeGlobally(2)
            | "Unpack Plata" >> beam.FlatMap(lambda x: x)
            | "Print Plata" >> beam.Map(lambda r: print("[PLATA]:", r))
        )

        (
            oro_minuto
            | "Oro Minuto a Global" >> beam.WindowInto(beam.window.GlobalWindows())
            | "Muestra Oro Minuto" >> beam.combiners.Sample.FixedSizeGlobally(2)
            | "Unpack Oro Minuto" >> beam.FlatMap(lambda x: x)
            | "Print Oro Minuto" >> beam.Map(lambda r: print("[ORO-MINUTO]:", r))
        )

        (
            oro_viajes
            | "Oro Viajes a Global" >> beam.WindowInto(beam.window.GlobalWindows())
            | "Muestra Oro Viajes" >> beam.combiners.Sample.FixedSizeGlobally(2)
            | "Unpack Oro Viajes" >> beam.FlatMap(lambda x: x)
            | "Print Oro Viajes" >> beam.Map(lambda r: print("[ORO-VIAJE]:", r))
        )


if __name__ == "__main__":
    run()