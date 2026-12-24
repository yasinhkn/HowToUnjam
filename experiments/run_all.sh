#!/usr/bin/env bash
# 3 senaryo x 2 mod x N seed koşusu. Depo kökünden çalıştırın (Git Bash, WSL veya Linux):
#
#   bash experiments/run_all.sh                       # sabit + adaptif (Docker altyapısı açık olmalı)
#   MODE=fixed bash experiments/run_all.sh            # yalnız sabit zamanlı (Kafka gerekmez, hızlı)
#   MODE=adaptive SPEED=1 bash experiments/run_all.sh # yalnız adaptif
#   BRIDGE=docker MODE=adaptive bash experiments/run_all.sh   # köprü Docker içinde çalışsın
#
# Değişkenler: SCENARIOS, SEEDS, MODE (all|fixed|adaptive), SPEED, BRIDGE (host|docker),
#              SKIP_DONE=1 (bitmiş koşuları atla, yarıda kalan iş devam eder), COOLDOWN (sn)
set -euo pipefail

SCENARIOS=${SCENARIOS:-"S1 S2 S3"}
SEEDS=${SEEDS:-"1 2 3 4 5"}
MODE=${MODE:-all}
SPEED=${SPEED:-1}
BRIDGE=${BRIDGE:-host}
SKIP_DONE=${SKIP_DONE:-1}
COOLDOWN=${COOLDOWN:-15}
PY=${PYTHON:-python}
COMPOSE="docker compose --env-file .env -f infra/docker-compose.yml"

if [[ "$MODE" == "all" || "$MODE" == "adaptive" ]]; then
  echo "[kontrol] Kafka erişimi..."
  "$PY" - <<'PYEOF' || { echo "HATA: Kafka'ya ulaşılamadı. Önce: docker compose --env-file .env -f infra/docker-compose.yml up -d"; exit 1; }
import os, sys
from confluent_kafka.admin import AdminClient
boot = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
try:
    AdminClient({"bootstrap.servers": boot}).list_topics(timeout=8)
except Exception as ex:
    print(ex); sys.exit(1)
print("Kafka tamam:", boot)
PYEOF
fi

run_one() {   # run_one <senaryo> <mod> <seed>
  local scen=$1 mode=$2 seed=$3
  local run="${scen}_${mode}_seed${seed}"
  if [[ "$SKIP_DONE" == "1" && -f "results/${run}/summary.xml" ]]; then
    echo "[atla] $run (zaten var)"; return
  fi
  local t0=$SECONDS
  if [[ "$mode" == "fixed" ]]; then
    "$PY" -m bridge.main --scenario "$scen" --mode fixed --seed "$seed" --kafka off
  elif [[ "$BRIDGE" == "docker" ]]; then
    $COMPOSE --profile sim run --rm bridge --scenario "$scen" --mode adaptive --seed "$seed" --speed "$SPEED"
    sleep "$COOLDOWN"
  else
    "$PY" -m bridge.main --scenario "$scen" --mode adaptive --seed "$seed" --speed "$SPEED"
    sleep "$COOLDOWN"
  fi
  echo "[bitti] $run  ($((SECONDS - t0)) sn)"
}

total=0
for seed in $SEEDS; do
  for scen in $SCENARIOS; do
    [[ "$MODE" != "adaptive" ]] && { run_one "$scen" fixed "$seed"; total=$((total + 1)); }
    [[ "$MODE" != "fixed" ]]    && { run_one "$scen" adaptive "$seed"; total=$((total + 1)); }
  done
done
echo "Toplam $total koşu işlendi. Analiz:"
"$PY" -m experiments.analyze
