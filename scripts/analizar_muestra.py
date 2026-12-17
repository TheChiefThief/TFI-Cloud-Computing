"""Analiza una muestra JSONL de Pub/Sub (NYC Taxi Rides) para caracterizacion de fuente."""

import argparse
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import sys


def percentile(sorted_vals, pct):
    """Calcula un percentil lineal sobre una lista ya ordenada."""
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f = int(k)
    c = min(f + 1, len(sorted_vals) - 1)
    if f == c:
        return float(sorted_vals[f])
    return float(sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f))


def parse_iso(ts_str):
    """Convierte una cadena ISO-8601 a datetime con zona horaria."""
    if not isinstance(ts_str, str):
        return None
    if ts_str.endswith("Z"):
        ts_str = ts_str[:-1] + "+00:00"
    return datetime.fromisoformat(ts_str)


def analyze_file(path: Path) -> str:
    """Procesa el archivo JSONL linea por linea y construye el reporte de estadisticas."""
    total_lines = 0
    valid_json = 0
    invalid_json = 0
    raw_file_bytes = 0
    payload_bytes_est = 0

    field_types = {}
    missing_counts = Counter()
    status_counts = Counter()
    anomalies = Counter()

    delays = []
    delay_neg = 0
    delay_gt_5 = 0
    delay_gt_60 = 0

    min_pull = None
    max_pull = None
    min_pub = None
    max_pub = None
    min_evt = None
    max_evt = None

    seen_exact = set()
    seen_ride_pt = set()
    dup_exact = 0
    dup_ride_pt = 0

    global_max_evt_ts = None
    out_of_order_global = 0
    per_ride_max_ts = {}
    out_of_order_per_ride = 0

    expected_fields = [
        "ride_id",
        "point_idx",
        "latitude",
        "longitude",
        "timestamp",
        "meter_reading",
        "meter_increment",
        "ride_status",
        "passenger_count",
    ]

    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            total_lines += 1
            raw_file_bytes += len(line.encode("utf-8"))
            line_stripped = line.strip()
            if not line_stripped:
                invalid_json += 1
                continue
            try:
                rec = json.loads(line_stripped)
                if not isinstance(rec, dict):
                    invalid_json += 1
                    continue
            except Exception:
                invalid_json += 1
                continue

            valid_json += 1
            for k, v in rec.items():
                field_types.setdefault(k, set()).add(type(v).__name__)

            # Estimacion del payload original del topico (sin _publish_time/_pull_time agregados en muestreo.py)
            orig_obj = {k: v for k, v in rec.items() if k not in ("_publish_time", "_pull_time")}
            payload_bytes_est += len(json.dumps(orig_obj, separators=(",", ":")).encode("utf-8"))

            for f in expected_fields:
                if f not in rec or rec[f] is None:
                    missing_counts[f] += 1

            status = rec.get("ride_status")
            if status in ("pickup", "enroute", "dropoff"):
                status_counts[status] += 1
            else:
                status_counts["otro_o_faltante"] += 1
                anomalies["ride_status_desconocido"] += 1

            # Tiempos
            evt_dt = None
            pub_dt = None
            pull_dt = None
            try:
                evt_dt = parse_iso(rec.get("timestamp"))
            except Exception:
                anomalies["timestamp_invalido"] += 1
            try:
                pub_dt = parse_iso(rec.get("_publish_time"))
            except Exception:
                pass
            try:
                pull_dt = parse_iso(rec.get("_pull_time"))
            except Exception:
                pass

            if pull_dt is not None:
                min_pull = pull_dt if min_pull is None or pull_dt < min_pull else min_pull
                max_pull = pull_dt if max_pull is None or pull_dt > max_pull else max_pull
            if pub_dt is not None:
                min_pub = pub_dt if min_pub is None or pub_dt < min_pub else min_pub
                max_pub = pub_dt if max_pub is None or pub_dt > max_pub else max_pub
            if evt_dt is not None:
                min_evt = evt_dt if min_evt is None or evt_dt < min_evt else min_evt
                max_evt = evt_dt if max_evt is None or evt_dt > max_evt else max_evt

                evt_ts = evt_dt.timestamp()
                if global_max_evt_ts is not None and evt_ts < global_max_evt_ts:
                    out_of_order_global += 1
                if global_max_evt_ts is None or evt_ts > global_max_evt_ts:
                    global_max_evt_ts = evt_ts

                ride_id = rec.get("ride_id")
                if ride_id is not None:
                    prev_ts = per_ride_max_ts.get(ride_id)
                    if prev_ts is not None and evt_ts < prev_ts:
                        out_of_order_per_ride += 1
                    if prev_ts is None or evt_ts > prev_ts:
                        per_ride_max_ts[ride_id] = evt_ts

                if pub_dt is not None:
                    d_sec = (pub_dt - evt_dt).total_seconds()
                    delays.append(d_sec)
                    if d_sec < 0:
                        delay_neg += 1
                    if d_sec > 5:
                        delay_gt_5 += 1
                    if d_sec > 60:
                        delay_gt_60 += 1

            # Duplicados
            key_exact = (rec.get("ride_id"), rec.get("point_idx"), rec.get("timestamp"))
            if key_exact in seen_exact:
                dup_exact += 1
            else:
                seen_exact.add(key_exact)

            key_rp = (rec.get("ride_id"), rec.get("point_idx"))
            if key_rp in seen_ride_pt:
                dup_ride_pt += 1
            else:
                seen_ride_pt.add(key_rp)

            # Rangos
            try:
                lat = float(rec["latitude"])
                lon = float(rec["longitude"])
                if not (40.4 <= lat <= 41.0 and -74.3 <= lon <= -73.6):
                    anomalies["coordenadas_fuera_nyc"] += 1
            except Exception:
                anomalies["coordenadas_invalidas"] += 1

            try:
                mr = float(rec["meter_reading"])
                if mr < 0:
                    anomalies["meter_reading_negativo"] += 1
            except Exception:
                anomalies["meter_reading_invalido"] += 1

            try:
                mi = float(rec["meter_increment"])
                if mi < 0:
                    anomalies["meter_increment_negativo"] += 1
            except Exception:
                anomalies["meter_increment_invalido"] += 1

            try:
                pax = int(rec["passenger_count"])
                if pax <= 0:
                    anomalies["passenger_count_menor_igual_0"] += 1
                elif pax > 8:
                    anomalies["passenger_count_mayor_8"] += 1
            except Exception:
                anomalies["passenger_count_invalido"] += 1

    dur_pull = (max_pull - min_pull).total_seconds() if (min_pull and max_pull) else 0.0
    dur_pub = (max_pub - min_pub).total_seconds() if (min_pub and max_pub) else 0.0
    dur_ref = dur_pull if dur_pull > 0 else dur_pub

    delays.sort()
    mean_delay = (sum(delays) / len(delays)) if delays else 0.0

    lines = []
    lines.append("=" * 72)
    lines.append("RESUMEN DE CARACTERIZACION - MUESTRA NYC TAXI RIDES (PUB/SUB)")
    lines.append("=" * 72)
    lines.append(f"Archivo analizado          : {path.name}")
    lines.append(f"Lineas totales             : {total_lines:,}")
    lines.append(f"JSON validos / invalidos   : {valid_json:,} / {invalid_json:,}")
    lines.append(f"Bytes archivo JSONL        : {raw_file_bytes:,} ({raw_file_bytes / (1024**2):.2f} MiB)")
    lines.append(f"Bytes payload orig. (est.) : {payload_bytes_est:,} ({payload_bytes_est / (1024**2):.2f} MiB)")
    lines.append("")
    lines.append("--- VENTANA TEMPORAL Y TASA ---")
    lines.append(f"Pull min -> max (UTC)      : {min_pull} -> {max_pull} ({dur_pull:.2f} s)")
    lines.append(f"Publish min -> max (UTC)   : {min_pub} -> {max_pub} ({dur_pub:.2f} s)")
    lines.append(f"Event min -> max           : {min_evt} -> {max_evt}")
    if dur_ref > 0:
        lines.append(f"Tasa promedio (mensajes/s) : {valid_json / dur_ref:.2f} msg/s")
        lines.append(f"Tasa payload orig. (KB/s)  : {(payload_bytes_est / 1024.0) / dur_ref:.2f} KB/s ({(payload_bytes_est / (1024**2)) / dur_ref:.3f} MiB/s)")
        lines.append(f"Tasa JSONL con meta (KB/s) : {(raw_file_bytes / 1024.0) / dur_ref:.2f} KB/s")
    lines.append("")
    lines.append("--- ESQUEMA OBSERVADO Y FALTANTES ---")
    for campo in sorted(field_types.keys()):
        tipos = ", ".join(sorted(field_types[campo]))
        falt = missing_counts.get(campo, 0)
        lines.append(f"  - {campo:<20} tipos=[{tipos}] | faltantes/null={falt:,}")
    lines.append("")
    lines.append("--- DISTRIBUCION POR ride_status ---")
    for st in ("enroute", "pickup", "dropoff", "otro_o_faltante"):
        c = status_counts.get(st, 0)
        pct = (100.0 * c / valid_json) if valid_json else 0.0
        lines.append(f"  - {st:<18}: {c:>10,} ({pct:6.2f}%)")
    plata_cnt = status_counts.get("pickup", 0) + status_counts.get("dropoff", 0)
    plata_pct = (100.0 * plata_cnt / valid_json) if valid_json else 0.0
    lines.append(f"  -> Solo pickup+dropoff: {plata_cnt:,} ({plata_pct:.2f}%) | Reduccion al filtrar enroute: {100.0 - plata_pct:.2f}%")
    lines.append("")
    lines.append("--- RETRASO EVENTO -> PUBLICACION (_publish_time - timestamp) ---")
    if delays:
        lines.append(f"  - Muestras evaluadas     : {len(delays):,}")
        lines.append(f"  - Minimo / Media / Max   : {delays[0]:.3f}s / {mean_delay:.3f}s / {delays[-1]:.3f}s")
        lines.append(f"  - Percentiles p50/p95/p99: {percentile(delays, 50):.3f}s / {percentile(delays, 95):.3f}s / {percentile(delays, 99):.3f}s")
        lines.append(f"  - Retraso < 0s           : {delay_neg:,}")
        lines.append(f"  - Retraso > 5s           : {delay_gt_5:,}")
        lines.append(f"  - Retraso > 60s          : {delay_gt_60:,}")
    lines.append("")
    lines.append("--- ANOMALIAS Y CALIDAD DE DATOS ---")
    lines.append(f"  - Viajes unicos (ride_id): {len(per_ride_max_ts):,}")
    lines.append(f"  - Duplicados exactos (ride_id, point_idx, timestamp): {dup_exact:,}")
    lines.append(f"  - Duplicados clave (ride_id, point_idx)             : {dup_ride_pt:,}")
    lines.append(f"  - Eventos desordenados globales (ts < max_ts)       : {out_of_order_global:,}")
    lines.append(f"  - Eventos desordenados por viaje (ts < prev_ride)   : {out_of_order_per_ride:,}")
    for anom_name in sorted(anomalies.keys()):
        lines.append(f"  - {anom_name:<43}: {anomalies[anom_name]:,}")
    lines.append("=" * 72)
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description="Analiza una muestra JSONL de taxirides-realtime.")
    parser.add_argument(
        "input_path",
        nargs="?",
        default="scripts/sample_dev_5000.jsonl",
        help="Ruta al archivo JSONL de entrada.",
    )
    parser.add_argument(
        "--output",
        default="",
        help="Ruta opcional para guardar el resumen en texto plano.",
    )
    args = parser.parse_args()
    report = analyze_file(Path(args.input_path))
    print(report)
    if args.output:
        out_path = Path(args.output)
        out_path.write_text(report, encoding="utf-8")


if __name__ == "__main__":
    main()
