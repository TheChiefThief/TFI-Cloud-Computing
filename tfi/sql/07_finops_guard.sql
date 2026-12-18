-- Valor Agregado (FinOps Activo): tabla historica y vista de Unit Economics + Circuit Breaker
-- Ubicacion del dataset taxis_oro: US

CREATE TABLE IF NOT EXISTS `tfi-cloud-taxis-2026.taxis_oro.reporte_finops_salud` (
  fecha_evaluacion TIMESTAMP,
  ventana_horas INT64,
  costo_bruto_dia_usd FLOAT64,
  costo_neto_dia_usd FLOAT64,
  costo_bruto_acumulado_usd FLOAT64,
  credito_restante_est_usd FLOAT64,
  viajes_procesados_dia INT64,
  costo_por_1k_viajes_usd FLOAT64,
  proyeccion_mensual_usd FLOAT64,
  reglas_calidad_fallidas INT64,
  jobs_dataflow_activos INT64,
  umbral_diario_usd FLOAT64,
  dry_run BOOL,
  accion_tomada STRING,
  motivo STRING
)
PARTITION BY DATE(fecha_evaluacion);

CREATE OR REPLACE VIEW `tfi-cloud-taxis-2026.taxis_oro.vw_looker_finops_salud` AS
SELECT
  fecha_evaluacion,
  DATETIME(fecha_evaluacion, 'America/Argentina/Buenos_Aires') AS fecha_arg,
  ventana_horas,
  costo_bruto_dia_usd,
  costo_neto_dia_usd,
  costo_bruto_acumulado_usd,
  credito_restante_est_usd,
  ROUND((costo_bruto_acumulado_usd / 300.0) * 100, 2) AS pct_presupuesto_consumido,
  viajes_procesados_dia,
  costo_por_1k_viajes_usd,
  proyeccion_mensual_usd,
  reglas_calidad_fallidas,
  jobs_dataflow_activos,
  umbral_diario_usd,
  dry_run,
  accion_tomada,
  motivo
FROM `tfi-cloud-taxis-2026.taxis_oro.reporte_finops_salud`;
