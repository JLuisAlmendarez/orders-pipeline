#!/usr/bin/env bash
# Mide el PICO de memoria de cada contenedor durante una corrida de orders_hourly (tarea 4, fase 6).
#
# Hace, en orden:
#   1. Mide 30 s con el sistema como está (la base).
#   2. Dispara orders_hourly y espera a que todas sus tareas terminen.
#   3. Mide 30 s más (el cierre).
#   4. Imprime el pico de cada contenedor contra su límite.
# Mientras tanto, una muestra cada ~5 s va a peak-mem.csv.
# Ctrl+C en cualquier momento: corta, pero igual imprime la tabla con lo medido hasta ahí.
#
# Uso: scripts/peak-mem.sh   (desde la raíz del repo, con el stack levantado)
set -uo pipefail

BASE_SEG=30
CIERRE_SEG=30
MAX_ESPERA_SEG=1800   # si la corrida no termina en 30 min, se deja de esperar
DAG=orders_hourly
SALIDA=peak-mem.csv

# docker stats da "1.34GiB / 1.5GiB"; esto lo pasa a MiB para poder comparar.
a_mib() {
  awk -v v="$1" 'BEGIN {
    n = v; sub(/[A-Za-z]+$/, "", n); u = v; sub(/^[0-9.]+/, "", u)
    f = (u == "GiB") ? 1024 : (u == "MiB") ? 1 : (u == "KiB") ? 1/1024 : (u == "B") ? 1/1048576 : 0
    printf "%.0f", n * f
  }'
}

# Toma muestras para siempre; corre en segundo plano y se detiene al final.
muestrear() {
  while true; do
    ahora=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}' | while IFS='|' read -r nombre uso; do
      echo "${ahora},${nombre#orders-pipeline-},$(a_mib "${uso%% / *}"),$(a_mib "${uso##* / }")" >> "$SALIDA"
    done
    sleep 3
  done
}

resumen() {
  echo
  echo "Pico por contenedor (MiB):"
  awk -F, 'NR > 1 {
    if ($3 > pico[$2]) pico[$2] = $3; lim[$2] = $4
  } END {
    printf "%-28s %8s %8s %6s\n", "contenedor", "pico", "límite", "uso"
    for (c in pico) printf "%-28s %8d %8d %5.0f%%\n", c, pico[c], lim[c], 100 * pico[c] / lim[c]
  }' "$SALIDA" | sort
  echo
  echo "Todas las muestras quedaron en $SALIDA"
}

# Al salir por cualquier motivo (fin normal, Ctrl+C o error): detener el muestreo y mostrar la tabla.
terminar() {
  trap - EXIT INT TERM
  kill "$PID_MUESTREO" 2>/dev/null
  wait "$PID_MUESTREO" 2>/dev/null
  resumen
  exit "${1:-0}"
}

airflow() {
  docker compose exec -T airflow-scheduler airflow "$@"
}

echo "timestamp,contenedor,mem_mib,limite_mib" > "$SALIDA"
muestrear &
PID_MUESTREO=$!
trap 'terminar 0' EXIT
trap 'echo; echo "Cortado con Ctrl+C."; terminar 130' INT TERM

echo "[1/4] Midiendo la base durante ${BASE_SEG}s..."
sleep "$BASE_SEG"

# Un run_id propio, para saber exactamente qué corrida seguir.
RUN_ID="medicion__$(date -u +%Y-%m-%dT%H-%M-%S)"
echo "[2/4] Disparando $DAG (run_id $RUN_ID)..."
if ! airflow dags trigger "$DAG" --run-id "$RUN_ID" > /dev/null; then
  echo "No se pudo disparar el DAG. ¿Está arriba airflow-scheduler y despausado $DAG?"
  terminar 1
fi

# La corrida terminó cuando hay estados finales y ninguna tarea sigue pendiente.
echo "      Esperando a que termine (revisa cada 15 s)..."
inicio=$(date +%s)
while true; do
  estados=$(airflow tasks states-for-dag-run "$DAG" "$RUN_ID" 2>/dev/null)
  pendientes=$(echo "$estados" | grep -cE 'queued|scheduled|running|up_for_retry|up_for_reschedule|restarting|deferred')
  finales=$(echo "$estados" | grep -cE 'success|failed|upstream_failed|skipped')
  echo "      $(( $(date +%s) - inicio ))s: terminadas=$finales pendientes=$pendientes"
  if [ "$finales" -gt 0 ] && [ "$pendientes" -eq 0 ]; then
    break
  fi
  if [ $(( $(date +%s) - inicio )) -ge "$MAX_ESPERA_SEG" ]; then
    echo "La corrida no terminó en ${MAX_ESPERA_SEG}s; dejo de esperar."
    break
  fi
  sleep 15
done
echo "      Estado final de las tareas:"
echo "$estados" | grep -E 'success|failed|upstream_failed|skipped' | sed 's/^/        /'

echo "[3/4] Midiendo el cierre durante ${CIERRE_SEG}s..."
sleep "$CIERRE_SEG"

echo "[4/4] Listo."
