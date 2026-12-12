#!/usr/bin/env bash
set -euo pipefail

PROJECT_ID="tfi-cloud-taxis-2026"
REGION="us-central1"
TZ="America/Argentina/Buenos_Aires"
SA="386842366237-compute@developer.gserviceaccount.com"
BASE_URL="https://workflowexecutions.googleapis.com/v1/projects/${PROJECT_ID}/locations/${REGION}/workflows"

# 1. Encendido programado: Lunes 14 de diciembre a las 08:00 (Argentina)
gcloud scheduler jobs create http sch-taxis-start \
  --location="${REGION}" \
  --schedule="0 8 14 12 *" \
  --time-zone="${TZ}" \
  --uri="${BASE_URL}/wf-taxis-start/executions" \
  --http-method=POST \
  --headers="Content-Type=application/json" \
  --message-body='{"argument":"{}"}' \
  --oauth-service-account-email="${SA}" \
  --oauth-token-scope="https://www.googleapis.com/auth/cloud-platform"

# 2. Apagado programado: Martes 15 de diciembre a las 08:00 (24h despues)
gcloud scheduler jobs create http sch-taxis-stop \
  --location="${REGION}" \
  --schedule="0 8 15 12 *" \
  --time-zone="${TZ}" \
  --uri="${BASE_URL}/wf-taxis-stop/executions" \
  --http-method=POST \
  --headers="Content-Type=application/json" \
  --message-body='{"argument":"{}"}' \
  --oauth-service-account-email="${SA}" \
  --oauth-token-scope="https://www.googleapis.com/auth/cloud-platform"

# 3. Enriquecimiento batch cada hora (minuto :15) - queda en pausa hasta el lunes
gcloud scheduler jobs create http sch-taxis-enriquecer \
  --location="${REGION}" \
  --schedule="15 * * * *" \
  --time-zone="${TZ}" \
  --uri="${BASE_URL}/wf-taxis-enriquecer/executions" \
  --http-method=POST \
  --headers="Content-Type=application/json" \
  --message-body='{"argument":"{}"}' \
  --oauth-service-account-email="${SA}" \
  --oauth-token-scope="https://www.googleapis.com/auth/cloud-platform"

gcloud scheduler jobs pause sch-taxis-enriquecer --location="${REGION}"
