-- Controles automáticos de calidad de datos (Consigna 7)
-- Evalúa últimas 24 horas usando filtros sobre columnas particionadas.

CREATE OR REPLACE PROCEDURE `tfi-cloud-taxis-2026.taxis_oro.sp_ejecutar_calidad`()
BEGIN
  INSERT INTO `tfi-cloud-taxis-2026.taxis_oro.auditoria_calidad`
    (fecha_ejecucion, regla, capa_evaluada, registros_anomalia, estado, detalle)

  -- Regla 1: Tarifas finales no negativas ni nulas en Capa Oro (últimas 24h)
  SELECT
    CURRENT_TIMESTAMP(),
    'R1_TARIFA_NO_NEGATIVA',
    'taxis_oro.resumen_viajes',
    COUNTIF(tarifa_final IS NULL OR tarifa_final < 0),
    IF(COUNTIF(tarifa_final IS NULL OR tarifa_final < 0) = 0, 'OK', 'FALLA'),
    'Verifica tarifas consolidadas >= 0 y no nulas en últimas 24h'
  FROM `tfi-cloud-taxis-2026.taxis_oro.resumen_viajes`
  WHERE inicio_viaje >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)

  UNION ALL

  -- Regla 2: Duración de viaje coherente (0 a 6 horas) en Capa Oro (últimas 24h)
  SELECT
    CURRENT_TIMESTAMP(),
    'R2_DURACION_VIAJE_VALIDA',
    'taxis_oro.resumen_viajes',
    COUNTIF(duracion_segundos < 0 OR duracion_segundos > 21600),
    IF(COUNTIF(duracion_segundos < 0 OR duracion_segundos > 21600) = 0, 'OK', 'FALLA'),
    'Verifica duración >= 0s y <= 6h en últimas 24h'
  FROM `tfi-cloud-taxis-2026.taxis_oro.resumen_viajes`
  WHERE inicio_viaje >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)

  UNION ALL

  -- Regla 3: Coordenadas dentro del bounding box de NYC en Capa Plata (últimas 24h)
  SELECT
    CURRENT_TIMESTAMP(),
    'R3_COORDENADAS_DENTRO_NYC',
    'taxis_plata.eventos_viaje',
    COUNTIF(latitude NOT BETWEEN 40.4 AND 41.0 OR longitude NOT BETWEEN -74.3 AND -73.6),
    IF(COUNTIF(latitude NOT BETWEEN 40.4 AND 41.0 OR longitude NOT BETWEEN -74.3 AND -73.6) = 0, 'OK', 'FALLA'),
    'Valida límites geográficos de NYC en Plata en últimas 24h'
  FROM `tfi-cloud-taxis-2026.taxis_plata.eventos_viaje`
  WHERE event_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)

  UNION ALL

  -- Regla 4: Rango de pasajeros válido (1 a 8) en Capa Plata (últimas 24h)
  SELECT
    CURRENT_TIMESTAMP(),
    'R4_PASAJEROS_RANGO_VALIDO',
    'taxis_plata.eventos_viaje',
    COUNTIF(passenger_count IS NULL OR passenger_count < 1 OR passenger_count > 8),
    IF(COUNTIF(passenger_count IS NULL OR passenger_count < 1 OR passenger_count > 8) = 0, 'OK', 'FALLA'),
    'Valida pasajeros entre 1 y 8 según contrato de datos'
  FROM `tfi-cloud-taxis-2026.taxis_plata.eventos_viaje`
  WHERE event_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)

  UNION ALL

  -- Regla 5: Viajes con inicio (pickup) y sin fin (dropoff) fuera de la última hora en curso
  SELECT
    CURRENT_TIMESTAMP(),
    'R5_VIAJES_CON_INICIO_SIN_FIN',
    'taxis_plata.eventos_viaje',
    cnt,
    IF(cnt = 0, 'OK', 'ADVERTENCIA'),
    'Detecta viajes iniciados hace >1h sin evento dropoff cerrado en Plata'
  FROM (
    SELECT COUNT(*) AS cnt
    FROM (
      SELECT ride_id
      FROM `tfi-cloud-taxis-2026.taxis_plata.eventos_viaje`
      WHERE event_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
        AND event_timestamp < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
      GROUP BY ride_id
      HAVING COUNTIF(ride_status = 'pickup') > 0
         AND COUNTIF(ride_status = 'dropoff') = 0
    )
  )

  UNION ALL

  -- Regla 6: Saltos bruscos de volumen o minutos en cero en Capa Oro (últimas 24h)
  SELECT
    CURRENT_TIMESTAMP(),
    'R6_SALTO_BRUSCO_VOLUMEN',
    'taxis_oro.metricas_minuto',
    cnt,
    IF(cnt = 0, 'OK', 'ALERTA'),
    'Detecta minutos con viajes > 3x promedio o en cero en últimas 24h'
  FROM (
    WITH dedup AS (
      SELECT
        window_start,
        viajes_en_curso
      FROM `tfi-cloud-taxis-2026.taxis_oro.metricas_minuto`
      WHERE window_start >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
      QUALIFY ROW_NUMBER() OVER (PARTITION BY window_start ORDER BY ultima_actualizacion DESC) = 1
    ),
    stats AS (
      SELECT
        COUNT(*) AS total_mins,
        AVG(viajes_en_curso) AS avg_viajes
      FROM dedup
    )
    SELECT COUNTIF(
      s.total_mins >= 5
      AND (d.viajes_en_curso = 0 OR d.viajes_en_curso > 3.0 * s.avg_viajes)
    ) AS cnt
    FROM dedup d
    CROSS JOIN stats s
  );
END;
