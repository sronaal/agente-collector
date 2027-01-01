#!/usr/bin/env bash
# Genera llamadas de prueba hacia las centrales. Ver README.md.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

uso() {
    cat <<'AYUDA'
Uso: ./llamar.sh <norte|sur> <atendida|abandonada|saliente|ocupada> [cantidad]
     ./llamar.sh trafico        llamadas variadas a ambas centrales hasta Ctrl+C

  atendida     un cliente llama a soporte y un agente le contesta
  abandonada   un cliente llama a ventas, nadie contesta y cuelga
  saliente     la extension 101 llama a un celular que contesta
  ocupada      la extension 101 llama a un celular ocupado
AYUDA
    exit 1
}

aleatorio() { echo $(($1 + RANDOM % ($2 - $1 + 1))); }

llamar() {
    local central=$1 tipo=$2 canal duracion
    local celular="300555$(printf '%03d' $((RANDOM % 1000)))"
    case $tipo in
        atendida)   canal="PJSIP/600@$central"; duracion=$(aleatorio 15 45) ;;
        abandonada) canal="PJSIP/601@$central"; duracion=$(aleatorio 8 25) ;;
        saliente)   canal="PJSIP/${celular}1@$central-101"; duracion=$(aleatorio 15 45) ;;
        ocupada)    canal="PJSIP/${celular}0@$central-101"; duracion=15 ;;
        *) uso ;;
    esac
    # Asterisk origina la llamada al aparecer el archivo; mv evita que lo lea a medias
    docker compose exec -T -u asterisk proveedor sh -c '
        f=$(mktemp) && cat > "$f" && mv "$f" /var/spool/asterisk/outgoing/' <<LLAMADA
Channel: $canal
CallerID: <${celular}5>
WaitTime: 45
MaxRetries: 0
Context: persona
Extension: s
Priority: 1
Setvar: DURACION=$duracion
LLAMADA
    echo "$(date +%T) $central: $tipo"
}

if [ "${1:-}" = trafico ]; then
    centrales=(norte sur)
    tipos=(atendida atendida atendida abandonada saliente ocupada)
    while true; do
        llamar "${centrales[RANDOM % 2]}" "${tipos[RANDOM % 6]}"
        sleep "$(aleatorio 4 12)"
    done
fi

[[ "${1:-}" =~ ^(norte|sur)$ && $# -ge 2 && "${3:-1}" =~ ^[0-9]+$ ]] || uso
for ((i = 0; i < ${3:-1}; i++)); do
    llamar "$1" "$2"
done
