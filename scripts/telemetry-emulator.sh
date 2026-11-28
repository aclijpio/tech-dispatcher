#!/usr/bin/env bash
# Эмулятор парка машин: получает JWT у Keycloak (client credentials) и шлёт телеметрию.
# Использование:
#   ./telemetry-emulator.sh [машин] [интервал_сек] [url]
#   ONCE=1 ./telemetry-emulator.sh 10 2    — один батч и выход (для smoke-теста)
#   SKIP_AUTH=1 ...                        — без токена (когда Keycloak не поднят)
set -euo pipefail

COUNT="${1:-10}"
INTERVAL="${2:-2}"
URL="${3:-http://localhost:8081/api/telemetry}"
KC_URL="${KC_URL:-http://localhost:8180}"
CLIENT_ID="${CLIENT_ID:-telemetry-emulator}"
CLIENT_SECRET="${CLIENT_SECRET:-telemetry-secret}"
TOKEN_URL="$KC_URL/realms/tech-dispatcher/protocol/openid-connect/token"

token=""
token_exp=0

get_token() {
  resp=$(curl -sS -X POST "$TOKEN_URL" \
    -d grant_type=client_credentials \
    -d client_id="$CLIENT_ID" \
    -d client_secret="$CLIENT_SECRET")
  token=$(printf '%s' "$resp" | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')
  exp_in=$(printf '%s' "$resp" | sed -n 's/.*"expires_in":\([0-9]*\).*/\1/p')
  if [ -z "$token" ]; then
    echo "WARN: токен не получен: $resp" >&2
    return 1
  fi
  # обновляем заранее, за 30 сек до конца жизни токена
  token_exp=$(( $(date +%s) + ${exp_in:-300} - 30 ))
}

echo "Эмулятор: ${COUNT} машин, интервал ${INTERVAL}s → ${URL}"

while true; do
  occ=$(( $(date +%s) * 1000 ))
  batch=""
  for ((i = 0; i < COUNT; i++)); do
    id=$(printf "v-%03d" "$i")
    lat=$(awk 'BEGIN{srand(); printf "%.5f", 55.74 + rand()*0.10}')
    lon=$(awk 'BEGIN{srand(); printf "%.5f", 52.39 + rand()*0.10}')
    fuel=$((5 + RANDOM % 95))
    temp=$(awk 'BEGIN{srand(); printf "%.1f", 68 + rand()*32}')
    status="OK"
    if [ $((RANDOM % 100)) -lt 2 ]; then status="BROKEN"; fi
    el=$(printf '{"device_id":"%s","status":"%s","latitude":%s,"longitude":%s,"fuel_level":%d,"temperature":%s,"occurred_at":%d}' \
      "$id" "$status" "$lat" "$lon" "$fuel" "$temp" "$occ")
    if [ -z "$batch" ]; then batch="$el"; else batch="$batch,$el"; fi
  done
  batch="[${batch}]"

  auth_args=()
  if [ "${SKIP_AUTH:-0}" != "1" ]; then
    if [ -z "$token" ] || [ "$(date +%s)" -ge "$token_exp" ]; then
      get_token || { sleep "$INTERVAL"; continue; }
    fi
    auth_args=(-H "Authorization: Bearer $token")
  fi

  if curl -s -o /dev/null -w "%{http_code}" -X POST -H "Content-Type: application/json" "${auth_args[@]}" -d "$batch" "$URL" | grep -q 202; then
    echo "sent ${COUNT} readings"
  else
    echo "WARN: ingest недоступен/отказано, повтор через ${INTERVAL}s" >&2
  fi

  if [ "${ONCE:-0}" = "1" ]; then exit 0; fi
  sleep "$INTERVAL"
done
