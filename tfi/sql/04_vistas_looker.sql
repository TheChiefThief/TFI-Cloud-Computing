-- Vistas de consumo para Looker Studio (Consignas 5, 7 y 8)
-- Proyecto: tfi-cloud-taxis-2026 | Dataset destino: taxis_oro (US)

CREATE OR REPLACE VIEW `tfi-cloud-taxis-2026.taxis_oro.vw_looker_ultimo_minuto` AS
SELECT
  window_start,
  window_end,
  DATETIME(window_start, 'America/New_York') AS ventana_inicio_nyc,
  viajes_en_curso,
  total_pasajeros,
  ROUND(ingresos_estimados, 2) AS ingresos_estimados,
  ultima_actualizacion AS ultima_actualizacion_utc,
  DATETIME(ultima_actualizacion, 'America/Argentina/Buenos_Aires') AS ultima_actualizacion_arg,
  TIMESTAMP_DIFF(ultima_actualizacion, window_end, SECOND) AS frescura_seg
FROM `tfi-cloud-taxis-2026.taxis_oro.metricas_minuto`
WHERE window_start >= TIMESTAMP('2026-01-01')
QUALIFY ROW_NUMBER() OVER (ORDER BY window_start DESC, ultima_actualizacion DESC) = 1;

CREATE OR REPLACE VIEW `tfi-cloud-taxis-2026.taxis_oro.vw_looker_metricas_minuto` AS
SELECT
  window_start,
  window_end,
  DATETIME(window_start, 'America/New_York') AS ventana_inicio_nyc,
  DATETIME(window_start, 'America/Argentina/Buenos_Aires') AS ventana_inicio_arg,
  viajes_en_curso,
  total_pasajeros,
  ROUND(ingresos_estimados, 2) AS ingresos_estimados,
  ultima_actualizacion,
  TIMESTAMP_DIFF(ultima_actualizacion, window_end, SECOND) AS frescura_seg
FROM `tfi-cloud-taxis-2026.taxis_oro.metricas_minuto`
WHERE window_start >= TIMESTAMP('2026-01-01')
QUALIFY ROW_NUMBER() OVER (PARTITION BY window_start ORDER BY ultima_actualizacion DESC) = 1;

CREATE OR REPLACE VIEW `tfi-cloud-taxis-2026.taxis_oro.vw_looker_viajes` AS
SELECT
  ride_id,
  inicio_viaje,
  fin_viaje,
  DATE(inicio_viaje, 'America/New_York') AS fecha_nyc,
  DATETIME(inicio_viaje, 'America/New_York') AS inicio_viaje_nyc,
  EXTRACT(HOUR FROM DATETIME(inicio_viaje, 'America/New_York')) AS hora_del_dia_nyc,
  CASE
    WHEN EXTRACT(HOUR FROM DATETIME(inicio_viaje, 'America/New_York')) BETWEEN 6 AND 11 THEN 'Mañana (06-11)'
    WHEN EXTRACT(HOUR FROM DATETIME(inicio_viaje, 'America/New_York')) BETWEEN 12 AND 17 THEN 'Tarde (12-17)'
    WHEN EXTRACT(HOUR FROM DATETIME(inicio_viaje, 'America/New_York')) BETWEEN 18 AND 23 THEN 'Noche (18-23)'
    ELSE 'Madrugada (00-05)'
  END AS franja_horaria_nyc,
  duracion_segundos,
  ROUND(duracion_segundos / 60.0, 2) AS duracion_minutos,
  tarifa_final,
  ROUND(SAFE_DIVIDE(tarifa_final, NULLIF(duracion_segundos / 60.0, 0)), 2) AS tarifa_por_minuto,
  pasajeros,
  COALESCE(barrio_origen, 'Sin zona') AS barrio_origen,
  COALESCE(zona_origen, 'Sin zona') AS zona_origen,
  COALESCE(barrio_destino, 'Sin zona') AS barrio_destino,
  COALESCE(zona_destino, 'Sin zona') AS zona_destino,
  CONCAT(COALESCE(barrio_origen, 'Sin zona'), ' -> ', COALESCE(barrio_destino, 'Sin zona')) AS ruta_barrios,
  IF(lat_origen IS NOT NULL AND lon_origen IS NOT NULL, FORMAT('%.5f,%.5f', lat_origen, lon_origen), NULL) AS coords_origen,
  IF(lat_destino IS NOT NULL AND lon_destino IS NOT NULL, FORMAT('%.5f,%.5f', lat_destino, lon_destino), NULL) AS coords_destino
FROM `tfi-cloud-taxis-2026.taxis_oro.viajes_enriquecidos`;

CREATE OR REPLACE VIEW `tfi-cloud-taxis-2026.taxis_oro.vw_looker_metricas_hora` AS
SELECT
  hora AS hora_utc,
  DATE(hora, 'America/New_York') AS fecha_nyc,
  DATETIME(hora, 'America/New_York') AS hora_nyc,
  EXTRACT(HOUR FROM DATETIME(hora, 'America/New_York')) AS hora_del_dia_nyc,
  total_viajes,
  total_pasajeros,
  ROUND(ingresos_totales, 2) AS ingresos_totales,
  ROUND(duracion_promedio_seg, 2) AS duracion_promedio_seg,
  ROUND(duracion_promedio_seg / 60.0, 2) AS duracion_promedio_min,
  ROUND(tarifa_promedio, 2) AS tarifa_promedio,
  ROUND(SAFE_DIVIDE(ingresos_totales, NULLIF(total_pasajeros, 0)), 2) AS ingreso_por_pasajero,
  ultima_actualizacion
FROM `tfi-cloud-taxis-2026.taxis_oro.metricas_hora`;

CREATE OR REPLACE VIEW `tfi-cloud-taxis-2026.taxis_oro.vw_looker_dlq_resumen` AS
SELECT
  TIMESTAMP_TRUNC(fecha_ingesta, HOUR) AS hora_ingesta_utc,
  DATETIME(TIMESTAMP_TRUNC(fecha_ingesta, HOUR), 'America/New_York') AS hora_ingesta_nyc,
  COALESCE(motivo_rechazo, 'SIN_MOTIVO') AS motivo_rechazo,
  COUNT(*) AS cantidad_rechazos
FROM `tfi-cloud-taxis-2026.taxis_errores.dlq_mensajes`
GROUP BY 1, 2, 3;

CREATE OR REPLACE VIEW `tfi-cloud-taxis-2026.taxis_oro.vw_looker_calidad_auditoria` AS
SELECT
  fecha_ejecucion AS fecha_ejecucion_utc,
  DATETIME(fecha_ejecucion, 'America/Argentina/Buenos_Aires') AS fecha_ejecucion_arg,
  regla,
  capa_evaluada,
  registros_anomalia,
  estado,
  detalle
FROM `tfi-cloud-taxis-2026.taxis_oro.auditoria_calidad`;
