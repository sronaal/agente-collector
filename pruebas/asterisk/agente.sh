#!/usr/bin/env bash
# Arranca en esta terminal el agente de una de las centrales de prueba.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

if [[ ! "${1:-}" =~ ^(norte|sur)$ || -z "${2:-}" ]]; then
    echo "Uso: ./agente.sh <norte|sur> <AGENT_ID>"
    echo "El AGENT_ID aparece al registrar la central en CallMetric."
    exit 1
fi

# Cambia si los puertos se modificaron en .env
destino=$(docker compose port "central-$1" 5038)

# Estas variables tienen prioridad sobre el .env del agente.
# Cada agente necesita su propio buffer.
export AGENT_ID=$2
export PBX_ID= EMPRESA_ID=
export AMI_HOST=${destino%:*} AMI_PORT=${destino##*:}
export AMI_USUARIO=callmetric AMI_SECRETO=callmetric_local
export BACKEND_URL=${BACKEND_URL:-http://localhost:8080}
export RUTA_BUFFER=/tmp/callmetric-$1/buffer.db
export CDR_REPORT_ACTIVE=false
export NIVEL_LOG=${NIVEL_LOG:-INFO}

cd ../..
python=.venv/bin/python
[ -x "$python" ] || python=python3
exec "$python" -m src.main
