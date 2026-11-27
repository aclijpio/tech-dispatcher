#!/usr/bin/env bash
# Эмулятор парка машин: раз в интервал шлёт батч телеметрии в telemetry-ingest.
# Использование:
#   ./telemetry-emulator.sh [машин] [интервал_сек] [url]   — бесконечный режим
#   ONCE=1 ./telemetry-emulator.sh 10 2                    — один батч и выход (для smoke-теста)
set -euo pipefail

COUNT="${1:-10}"
INTERVAL="${2:-2}"
URL="${3:-http://localhost:8081/api/telemetry}"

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

  if curl -s -o /dev/null -w "%{http_code}" -X POST -H "Content-Type: application/json" -d "$batch" "$URL" | grep -q 202; then
    echo "sent ${COUNT} readings"
  else
    echo "WARN: ingest недоступен, повтор через ${INTERVAL}s" >&2
  fi

  if [ "${ONCE:-0}" = "1" ]; then exit 0; fi
  sleep "$INTERVAL"
done
