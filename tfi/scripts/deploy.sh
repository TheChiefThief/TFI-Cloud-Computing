#!/usr/bin/env bash
# Despliegue reproducible desde cero en Google Cloud (us-central1 / BigQuery US).
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-tfi-cloud-taxis-2026}"
REGION="${REGION:-us-central1}"
BUCKET_NAME="${BUCKET_NAME:-${PROJECT_ID}-tfi-taxis}"
AR_REPO="${AR_REPO:-tfi-taxis-repo}"
IMAGE_URI="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/taxis-streaming:latest"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TFI_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
ROOT_DIR="$(cd "${TFI_DIR}/.." && pwd)"

gcloud config set project "${PROJECT_ID}" >/dev/null
PROJECT_NUMBER=$(gcloud projects describe "${PROJECT_ID}" --format="value(projectNumber)")
COMPUTE_SA="${SERVICE_ACCOUNT:-${PROJECT_NUMBER}-compute@developer.gserviceaccount.com}"

echo "1/7 Habilitando APIs necesarias..."
gcloud services enable \
  pubsub.googleapis.com \
  dataflow.googleapis.com \
  bigquery.googleapis.com \
  bigquerydatatransfer.googleapis.com \
  workflows.googleapis.com \
  cloudscheduler.googleapis.com \
  monitoring.googleapis.com \
  logging.googleapis.com \
  artifactregistry.googleapis.com \
  cloudbuild.googleapis.com \
  storage.googleapis.com \
  --quiet

echo "2/7 Creando bucket GCS y repositorio Artifact Registry..."
if ! gcloud storage buckets describe "gs://${BUCKET_NAME}" >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${BUCKET_NAME}" --location="${REGION}" --uniform-bucket-level-access
fi
gcloud storage cp "${TFI_DIR}/orquestacion/taxi_schema.json" "gs://${BUCKET_NAME}/templates/taxi_schema.json"

if ! gcloud artifacts repositories describe "${AR_REPO}" --location="${REGION}" >/dev/null 2>&1; then
  gcloud artifacts repositories create "${AR_REPO}" --repository-format=docker --location="${REGION}"
fi

echo "3/7 Desplegando DDL, Stored Procedures y Vistas en BigQuery..."
for sql_file in \
  "${TFI_DIR}/sql/01_crear_tablas.sql" \
  "${TFI_DIR}/sql/01_ddl_oro_batch.sql" \
  "${TFI_DIR}/sql/05_calidad_datos.sql" \
  "${TFI_DIR}/sql/02_sp_enriquecer_oro.sql" \
  "${TFI_DIR}/sql/03_sp_reprocesar_oro.sql" \
  "${TFI_DIR}/sql/04_vistas_looker.sql" \
  "${TFI_DIR}/sql/07_finops_guard.sql"
do
  echo "  -> Ejecutando $(basename "${sql_file}") (US)"
  bq query --use_legacy_sql=false --location=US < "${sql_file}"
done

echo "  -> Ejecutando 06_vista_billing.sql (${REGION})"
bq query --use_legacy_sql=false --location="${REGION}" < "${TFI_DIR}/sql/06_vista_billing.sql" || true

echo "4/7 Compilando imagen Flex Template con Kaniko y publicando especificacion..."
TMP_CB=$(mktemp)
cat > "${TMP_CB}" <<EOF
steps:
  - name: 'gcr.io/kaniko-project/executor:latest'
    args:
      - '--dockerfile=tfi/beam/Dockerfile'
      - '--context=dir://tfi/beam'
      - '--destination=${IMAGE_URI}'
      - '--cache=true'
EOF
gcloud builds submit --config="${TMP_CB}" "${ROOT_DIR}"
rm -f "${TMP_CB}"

gcloud dataflow flex-template build "gs://${BUCKET_NAME}/templates/taxis-streaming.json" \
  --image="${IMAGE_URI}" \
  --sdk-language="PYTHON" \
  --metadata-file="${TFI_DIR}/beam/metadata.json"

echo "5/7 Desplegando Cloud Workflows..."
for pair in \
  "wf-taxis-start:start_pipeline.yaml" \
  "wf-taxis-stop:stop_pipeline.yaml" \
  "wf-taxis-enriquecer:enriquecer_oro.yaml" \
  "wf-taxis-reproceso:reproceso.yaml" \
  "wf-taxis-contingencia:wf-taxis-contingencia.yaml" \
  "wf-taxis-finops-guard:wf_finops_guard.yaml"
do
  wf_name="${pair%%:*}"
  wf_file="${pair##*:}"
  gcloud workflows deploy "${wf_name}" \
    --location="${REGION}" \
    --source="${TFI_DIR}/orquestacion/${wf_file}" \
    --service-account="${COMPUTE_SA}"
done

echo "6/7 Configurando Cloud Scheduler (pausado por defecto)..."
PROJECT_ID="${PROJECT_ID}" REGION="${REGION}" SERVICE_ACCOUNT="${COMPUTE_SA}" \
  bash "${TFI_DIR}/orquestacion/setup_scheduler.sh"

echo "7/7 Creando dashboards de Cloud Monitoring (si no existen)..."
for dash in "${TFI_DIR}/observabilidad/dashboard_monitoring.json" "${TFI_DIR}/observabilidad/dashboard_calidad_custom.json"; do
  if [[ -f "${dash}" ]]; then
    gcloud monitoring dashboards create --config-from-file="${dash}" || true
  fi
done

echo "Despliegue completo. Para iniciar una corrida controlada: gcloud workflows run wf-taxis-start --location=${REGION}"
