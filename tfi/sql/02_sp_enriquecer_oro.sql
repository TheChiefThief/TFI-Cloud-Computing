CREATE OR REPLACE PROCEDURE `tfi-cloud-taxis-2026.taxis_oro.sp_enriquecer_oro`()
BEGIN
  -- 1) Enriquecer viajes recientes (últimas 48h) con zona y barrio de origen/destino usando ST_CONTAINS
  MERGE `tfi-cloud-taxis-2026.taxis_oro.viajes_enriquecidos` T
  USING (
    WITH viajes_unicos AS (
      SELECT *
      FROM `tfi-cloud-taxis-2026.taxis_oro.resumen_viajes`
      WHERE inicio_viaje >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 DAY)
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY ride_id
        ORDER BY fin_viaje DESC, tarifa_final DESC
      ) = 1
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
    FROM viajes_unicos v
    LEFT JOIN `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom` zo
      ON ST_CONTAINS(zo.zone_geom, SAFE.ST_GEOGPOINT(v.lon_origen, v.lat_origen))
    LEFT JOIN `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom` zd
      ON ST_CONTAINS(zd.zone_geom, SAFE.ST_GEOGPOINT(v.lon_destino, v.lat_destino))
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY v.ride_id
      ORDER BY zo.zone_name, zd.zone_name
    ) = 1
  ) S
  ON T.ride_id = S.ride_id
  WHEN MATCHED THEN
    UPDATE SET
      inicio_viaje = S.inicio_viaje,
      fin_viaje = S.fin_viaje,
      duracion_segundos = S.duracion_segundos,
      tarifa_final = S.tarifa_final,
      pasajeros = S.pasajeros,
      zona_origen = S.zona_origen,
      barrio_origen = S.barrio_origen,
      zona_destino = S.zona_destino,
      barrio_destino = S.barrio_destino,
      fecha_procesamiento = S.fecha_procesamiento
  WHEN NOT MATCHED THEN
    INSERT ROW;

  -- 2) Recalcular métricas agregadas por hora (últimas 48h)
  MERGE `tfi-cloud-taxis-2026.taxis_oro.metricas_hora` T
  USING (
    SELECT
      TIMESTAMP_TRUNC(inicio_viaje, HOUR) AS hora,
      COUNT(*) AS total_viajes,
      SUM(pasajeros) AS total_pasajeros,
      ROUND(SUM(tarifa_final), 2) AS ingresos_totales,
      ROUND(AVG(duracion_segundos), 2) AS duracion_promedio_seg,
      ROUND(AVG(tarifa_final), 2) AS tarifa_promedio,
      CURRENT_TIMESTAMP() AS ultima_actualizacion
    FROM `tfi-cloud-taxis-2026.taxis_oro.viajes_enriquecidos`
    WHERE inicio_viaje >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 DAY)
    GROUP BY hora
  ) S
  ON T.hora = S.hora
  WHEN MATCHED THEN
    UPDATE SET
      total_viajes = S.total_viajes,
      total_pasajeros = S.total_pasajeros,
      ingresos_totales = S.ingresos_totales,
      duracion_promedio_seg = S.duracion_promedio_seg,
      tarifa_promedio = S.tarifa_promedio,
      ultima_actualizacion = S.ultima_actualizacion
  WHEN NOT MATCHED THEN
    INSERT ROW;

  -- 3) Registrar resumen en calidad_resultados y ejecutar los 6 controles completos
  INSERT INTO `tfi-cloud-taxis-2026.taxis_oro.calidad_resultados`
  SELECT
    CURRENT_TIMESTAMP() AS fecha_ejecucion,
    'tarifas_invalidas_en_oro' AS regla,
    COUNTIF(tarifa_final IS NULL OR tarifa_final < 0) AS registros_afectados,
    IF(COUNTIF(tarifa_final IS NULL OR tarifa_final < 0) = 0, 'OK', 'ALERTA') AS estado
  FROM `tfi-cloud-taxis-2026.taxis_oro.viajes_enriquecidos`
  WHERE inicio_viaje >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 DAY);

  CALL `tfi-cloud-taxis-2026.taxis_oro.sp_ejecutar_calidad`();
END;
