-- Vista de costos por hora sobre Billing Export (Consigna 8 - FinOps)
-- Ubicacion del dataset billing_export: us-central1

CREATE OR REPLACE VIEW `tfi-cloud-taxis-2026.billing_export.vw_looker_costos_hora` AS
SELECT
  TIMESTAMP_TRUNC(usage_start_time, HOUR) AS hora_utc,
  DATETIME(TIMESTAMP_TRUNC(usage_start_time, HOUR), 'America/Argentina/Buenos_Aires') AS hora_arg,
  service.description AS servicio,
  ROUND(SUM(cost), 4) AS costo_bruto_usd,
  ROUND(SUM(IFNULL((SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)), 4) AS creditos_usd,
  ROUND(SUM(cost) + SUM(IFNULL((SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)), 4) AS costo_neto_usd
FROM `tfi-cloud-taxis-2026.billing_export.gcp_billing_export_v1_01E7AB_EB7C0A_A13292`
WHERE _PARTITIONTIME >= TIMESTAMP('2026-12-01')
GROUP BY 1, 2, 3;
