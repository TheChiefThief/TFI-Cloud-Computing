-- Datasets de la arquitectura Medallion (BigQuery US)
CREATE SCHEMA IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_errores`
OPTIONS(location="US");

CREATE SCHEMA IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_plata`
OPTIONS(location="US");

CREATE SCHEMA IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_oro`
OPTIONS(location="US");

-- Tabla Dead-Letter (mensajes inválidos o malformados)
CREATE TABLE IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_errores.dlq_mensajes` (
  raw_payload STRING,
  motivo_rechazo STRING,
  fecha_ingesta TIMESTAMP
);

-- Capa Plata (solo eventos pickup y dropoff validados)
CREATE TABLE IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_plata.eventos_viaje` (
  ride_id STRING,
  ride_status STRING,
  event_timestamp TIMESTAMP,
  latitude FLOAT64,
  longitude FLOAT64,
  meter_reading FLOAT64,
  passenger_count INT64,
  processing_timestamp TIMESTAMP
)
PARTITION BY DATE(event_timestamp);

-- Capa Oro 1: Métricas agregadas en ventanas fijas de 1 minuto
CREATE TABLE IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_oro.metricas_minuto` (
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  viajes_en_curso INT64,
  total_pasajeros INT64,
  ingresos_estimados FLOAT64,
  ultima_actualizacion TIMESTAMP
)
PARTITION BY DATE(window_start);

-- Capa Oro 2: Resumen consolidado por viaje (ventana de sesión por ride_id)
CREATE TABLE IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_oro.resumen_viajes` (
  ride_id STRING,
  inicio_viaje TIMESTAMP,
  fin_viaje TIMESTAMP,
  duracion_segundos FLOAT64,
  tarifa_final FLOAT64,
  lat_origen FLOAT64,
  lon_origen FLOAT64,
  lat_destino FLOAT64,
  lon_destino FLOAT64,
  pasajeros INT64
)
PARTITION BY DATE(inicio_viaje);
