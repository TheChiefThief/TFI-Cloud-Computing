#!/usr/bin/env bash
# Eliminacion completa de recursos post-defensa (Modalidad y Entregables).
set -euo pipefail

if [[ "${1:-}" != "--confirm" ]]; then
  echo "USO: $0 --confirm"
  echo "Este script elimina jobs de Dataflow, Scheduler, Workflows, Pub/Sub, BigQuery (taxis_*), GCS y Artifact Registry."
  exit 1
fi

PROJECT_ID="${PROJECT_ID:-tfi-cloud-taxis-2026}"
REGION="${REGION:-us-central1}"
BUCKET_NAME="${BUCKET_NAME:-${PROJECT_ID}-tfi-taxis}"
AR_REPO="${AR_REPO:-tfi-taxis-repo}"

gcloud config set project "${PROJECT_ID}" >/dev/null

echo "1/6 Cancelando jobs activos de Dataflow..."
for job_id in $(gcloud dataflow jobs list --region="${REGION}" --status=active --format="value(id)"); do
  gcloud dataflow jobs cancel "${job_id}" --region="${REGION}" --quiet || true
done

echo "2/6 Eliminando Cloud Scheduler y Workflows..."
for sch in sch-taxis-start sch-taxis-stop sch-taxis-enriquecer sch-taxis-finops-guard; do
  gcloud scheduler jobs delete "${sch}" --location="${REGION}" --quiet || true
done
for wf in wf-taxis-start wf-taxis-stop wf-taxis-enriquecer wf-taxis-reproceso wf-taxis-contingencia wf-taxis-finops-guard; do
  gcloud workflows delete "${wf}" --location="${REGION}" --quiet || true
done

echo "3/6 Eliminando suscripciones y topicos propios de Pub/Sub..."
for sub in taxis-streaming-sub taxis-contingencia-sub; do
  gcloud pubsub subscriptions delete "${sub}" --quiet || true
done
gcloud pubsub topics delete taxirides-contingencia --quiet || true

echo "4/6 Eliminando datasets de BigQuery (taxis_errores, taxis_plata, taxis_oro)..."
for ds in taxis_errores taxis_plata taxis_oro; do
  bq rm -r -f -d "${PROJECT_ID}:${ds}" || true
done

echo "5/6 Eliminando repositorio Artifact Registry..."
gcloud artifacts repositories delete "${AR_REPO}" --location="${REGION}" --quiet || true

echo "6/6 Eliminando bucket GCS de artefactos..."
gcloud storage rm -r "gs://${BUCKET_NAME}" --quiet || true

echo "Limpieza completa finalizada en ${PROJECT_ID}. Toma captura de consola para documentar el cierre."
