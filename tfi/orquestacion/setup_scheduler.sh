#!/usr/bin/env bash
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-tfi-cloud-taxis-2026}"
REGION="${REGION:-us-central1}"
TZ="America/Argentina/Buenos_Aires"
PROJECT_NUMBER=$(gcloud projects describe "${PROJECT_ID}" --format="value(projectNumber)")
SA="${SERVICE_ACCOUNT:-${PROJECT_NUMBER}-compute@developer.gserviceaccount.com}"
BASE_URL="https://workflowexecutions.googleapis.com/v1/projects/${PROJECT_ID}/locations/${REGION}/workflows"

upsert_scheduler() {
  local name="$1"
  local schedule="$2"
  local workflow="$3"
  local body="${4:-{\"argument\":\"{}\"}}"

  if gcloud scheduler jobs describe "${name}" --location="${REGION}" >/dev/null 2>&1; then
    gcloud scheduler jobs update http "${name}" \
      --location="${REGION}" \
      --schedule="${schedule}" \
      --time-zone="${TZ}" \
      --uri="${BASE_URL}/${workflow}/executions" \
      --http-method=POST \
      --update-headers="Content-Type=application/json" \
      --message-body="${body}" \
      --oauth-service-account-email="${SA}" \
      --oauth-token-scope="https://www.googleapis.com/auth/cloud-platform" \
      --quiet
  else
    gcloud scheduler jobs create http "${name}" \
      --location="${REGION}" \
      --schedule="${schedule}" \
      --time-zone="${TZ}" \
      --uri="${BASE_URL}/${workflow}/executions" \
      --http-method=POST \
      --headers="Content-Type=application/json" \
      --message-body="${body}" \
      --oauth-service-account-email="${SA}" \
      --oauth-token-scope="https://www.googleapis.com/auth/cloud-platform" \
      --quiet
  fi
}

# 1. Encendido programado diario (ventana de 12h: 08:00 a 20:00 ART)
upsert_scheduler "sch-taxis-start" "0 8 * * *" "wf-taxis-start"

# 2. Apagado programado diario (20:00 ART)
upsert_scheduler "sch-taxis-stop" "0 20 * * *" "wf-taxis-stop"

# 3. Enriquecimiento batch y controles de calidad cada hora (minuto :15)
upsert_scheduler "sch-taxis-enriquecer" "15 * * * *" "wf-taxis-enriquecer"

# 4. Watchdog FinOps activo y Circuit Breaker cada hora (minuto :30)
upsert_scheduler "sch-taxis-finops-guard" "30 * * * *" "wf-taxis-finops-guard" '{"argument":"{\"max_daily_usd\":15.0,\"dry_run\":false}"}'

# Todos quedan pausados por defecto hasta iniciar la ventana planificada
for job in sch-taxis-start sch-taxis-stop sch-taxis-enriquecer sch-taxis-finops-guard; do
  gcloud scheduler jobs pause "${job}" --location="${REGION}" --quiet
done

echo "Cloud Scheduler configurado y pausado hasta iniciar ventana operativa."
