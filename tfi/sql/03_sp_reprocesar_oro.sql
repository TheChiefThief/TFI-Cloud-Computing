CREATE OR REPLACE PROCEDURE `tfi-cloud-taxis-2026.taxis_oro.sp_reprocesar_oro`(
  fecha_inicio TIMESTAMP,
  fecha_fin TIMESTAMP
)
BEGIN
  -- 1) Borrar el rango a reprocesar para garantizar idempotencia
  DELETE FROM `tfi-cloud-taxis-2026.taxis_oro.viajes_enriquecidos`
  WHERE inicio_viaje >= fecha_inicio AND inicio_viaje < fecha_fin;

  -- 2) Reconstruir viajes desde taxis_plata.eventos_viaje (incluye +2h para viajes que cruzan de hora)
  INSERT INTO `tfi-cloud-taxis-2026.taxis_oro.viajes_enriquecidos`
  WITH viajes_plata AS (
    SELECT
      ride_id,
      MIN(event_timestamp) AS inicio_viaje,
      MAX(event_timestamp) AS fin_viaje,
      CAST(TIMESTAMP_DIFF(MAX(event_timestamp), MIN(event_timestamp), SECOND) AS FLOAT64) AS duracion_segundos,
      ROUND(MAX(meter_reading), 2) AS tarifa_final,
      MAX(passenger_count) AS pasajeros,
      ARRAY_AGG(latitude ORDER BY event_timestamp ASC LIMIT 1)[OFFSET(0)] AS lat_origen,
      ARRAY_AGG(longitude ORDER BY event_timestamp ASC LIMIT 1)[OFFSET(0)] AS lon_origen,
      ARRAY_AGG(latitude ORDER BY event_timestamp DESC LIMIT 1)[OFFSET(0)] AS lat_destino,
      ARRAY_AGG(longitude ORDER BY event_timestamp DESC LIMIT 1)[OFFSET(0)] AS lon_destino
    FROM `tfi-cloud-taxis-2026.taxis_plata.eventos_viaje`
    WHERE event_timestamp >= fecha_inicio
      AND event_timestamp < TIMESTAMP_ADD(fecha_fin, INTERVAL 2 HOUR)
    GROUP BY ride_id
    HAVING MIN(event_timestamp) >= fecha_inicio
       AND MIN(event_timestamp) < fecha_fin
  )
  SELECT
    v.ride_id,
    v.inicio_viaje,
    v.fin_viaje,
    v.duracion_segundos,
    v.tarifa_final,
    v.pasajeros,
    v.lat_origen,
    v.lon_origen,
    COALESCE(zo.zone_name, 'Sin zona NYC') AS zona_origen,
    COALESCE(zo.borough, 'Sin barrio') AS barrio_origen,
    v.lat_destino,
    v.lon_destino,
    COALESCE(zd.zone_name, 'Sin zona NYC') AS zona_destino,
    COALESCE(zd.borough, 'Sin barrio') AS barrio_destino,
    CURRENT_TIMESTAMP() AS fecha_procesamiento
  FROM viajes_plata v
  LEFT JOIN `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom` zo
    ON ST_CONTAINS(zo.zone_geom, SAFE.ST_GEOGPOINT(v.lon_origen, v.lat_origen))
  LEFT JOIN `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom` zd
    ON ST_CONTAINS(zd.zone_geom, SAFE.ST_GEOGPOINT(v.lon_destino, v.lat_destino))
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY v.ride_id
    ORDER BY zo.zone_name, zd.zone_name
  ) = 1;

  -- 3) Recalcular las horas afectadas en metricas_hora
  DELETE FROM `tfi-cloud-taxis-2026.taxis_oro.metricas_hora`
  WHERE hora >= TIMESTAMP_TRUNC(fecha_inicio, HOUR)
    AND hora <= TIMESTAMP_TRUNC(fecha_fin, HOUR);

  INSERT INTO `tfi-cloud-taxis-2026.taxis_oro.metricas_hora`
  SELECT
    TIMESTAMP_TRUNC(inicio_viaje, HOUR) AS hora,
    COUNT(*) AS total_viajes,
    SUM(pasajeros) AS total_pasajeros,
    ROUND(SUM(tarifa_final), 2) AS ingresos_totales,
    ROUND(AVG(duracion_segundos), 2) AS duracion_promedio_seg,
    ROUND(AVG(tarifa_final), 2) AS tarifa_promedio,
    CURRENT_TIMESTAMP() AS ultima_actualizacion
  FROM `tfi-cloud-taxis-2026.taxis_oro.viajes_enriquecidos`
  WHERE inicio_viaje >= TIMESTAMP_TRUNC(fecha_inicio, HOUR)
    AND inicio_viaje < TIMESTAMP_ADD(TIMESTAMP_TRUNC(fecha_fin, HOUR), INTERVAL 1 HOUR)
  GROUP BY hora;
END;
