-- Viajes enriquecidos con zona y barrio de origen y destino (NYC)
CREATE TABLE IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_oro.viajes_enriquecidos` (
  ride_id STRING,
  inicio_viaje TIMESTAMP,
  fin_viaje TIMESTAMP,
  duracion_segundos FLOAT64,
  tarifa_final FLOAT64,
  pasajeros INT64,
  lat_origen FLOAT64,
  lon_origen FLOAT64,
  zona_origen STRING,
  barrio_origen STRING,
  lat_destino FLOAT64,
  lon_destino FLOAT64,
  zona_destino STRING,
  barrio_destino STRING,
  fecha_procesamiento TIMESTAMP
)
PARTITION BY DATE(inicio_viaje);

-- Agregados por hora para análisis y tablero en Looker Studio
CREATE TABLE IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_oro.metricas_hora` (
  hora TIMESTAMP,
  total_viajes INT64,
  total_pasajeros INT64,
  ingresos_totales FLOAT64,
  duracion_promedio_seg FLOAT64,
  tarifa_promedio FLOAT64,
  ultima_actualizacion TIMESTAMP
)
PARTITION BY DATE(hora);

-- Registro resumido de control al cierre de sp_enriquecer_oro()
CREATE TABLE IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_oro.calidad_resultados` (
  fecha_ejecucion TIMESTAMP,
  regla STRING,
  registros_afectados INT64,
  estado STRING
);

-- Auditoría integral de controles automáticos de calidad (Consigna 7)
CREATE TABLE IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_oro.auditoria_calidad` (
  fecha_ejecucion TIMESTAMP,
  regla STRING,
  capa_evaluada STRING,
  registros_anomalia INT64,
  estado STRING,
  detalle STRING
);
