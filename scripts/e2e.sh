#!/usr/bin/env bash
# Recette de bout en bout sur la pile Docker : fonctionnement nominal et incidents contrôlés.
# Prérequis : pile neuve lancée sans planification, pour un déroulé déterministe :
#   BIKESHARE_SCHEDULES=off docker compose up -d --build --wait
set -euo pipefail
cd "$(dirname "$0")/.."

EXAMPLE='{"season":3,"yr":1,"mnth":7,"hr":17,"holiday":0,"weekday":3,"workingday":1,"weathersit":1,"temp":0.74,"atemp":0.68,"hum":0.45,"windspeed":0.19}'
API=http://localhost:8000

step() { printf '\n==> %s\n' "$*"; }
fail() { printf 'ÉCHEC : %s\n' "$*" >&2; exit 1; }
atelier() { docker compose exec -T pipeline python atelier.py "$@"; }
sql() { docker compose exec -T postgres psql -U "${POSTGRES_USER:-bikeshare}" -tAc "$1"; }
json() { python3 -c "import json, sys; print(json.load(sys.stdin)$1)"; }
status() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
served_version() { curl -sf --retry 5 --retry-delay 2 "$API/model" | json "['version']"; }
wait_until() {  # wait_until <secondes> <description> <commande…>
  local deadline=$((SECONDS + $1)) what=$2; shift 2
  until "$@" >/dev/null 2>&1; do
    [ "$SECONDS" -lt "$deadline" ] || fail "délai dépassé : $what"
    sleep 3
  done
}
version_is() { [ "$(curl -sf "$API/model" | json "['version']")" = "$1" ]; }
# Chaque worker Uvicorn suit l'alias de son côté : plusieurs requêtes pour les toucher tous.
all_workers() { for _ in 1 2 3 4 5 6 7 8 9 10 11 12; do "$@" || return 1; done; }

step "1. Démarrage : données téléchargées, historique livré, déploiements servis"
wait_until 300 "déploiement bike-pipeline" curl -sf http://localhost:4200/api/deployments/name/bike-pipeline/bike-pipeline
[ "$(docker compose exec -T pipeline sh -c 'ls /data/landing | wc -l')" -ge 14 ] || fail "historique initial absent"

step "2. Premier entraînement orchestré par Prefect, promotion et chargement par l'API"
atelier trigger
wait_until 120 "modèle chargé par tous les workers de l'API" all_workers curl -sf "$API/ready"
first=$(served_version)
echo "Version servie : v$first"

step "3. Prédiction en ligne, prédiction par lot, retour terrain"
prediction=$(curl -sf "$API/predict" -H 'content-type: application/json' -d "$EXAMPLE")
echo "$prediction"
id=$(echo "$prediction" | json "['prediction_id']")
[ "$(echo "$prediction" | json "['model_version']")" = "$first" ] || fail "version absente de la réponse"
batch="{\"instances\":[$EXAMPLE,$EXAMPLE]}"
feedback="{\"prediction_id\":\"$id\",\"actual_cnt\":580}"
invalid="${EXAMPLE/0.45/1.45}"
[ "$(status "$API/predict/batch" -H 'content-type: application/json' -d "$batch")" = 200 ] || fail "lot"
[ "$(status "$API/feedback" -H 'content-type: application/json' -d "$feedback")" = 201 ] || fail "feedback"
[ "$(status "$API/feedback" -H 'content-type: application/json' -d "$feedback")" = 409 ] || fail "doublon de feedback"
[ "$(status "$API/predict" -H 'content-type: application/json' -d "$invalid")" = 422 ] || fail "entrée invalide acceptée"

step "4. Incident : lot de données invalide"
atelier inject-bad-batch
if atelier trigger; then fail "le lot corrompu n'a pas interrompu l'entraînement"; fi
[ "$(sql "SELECT count(*) FROM alerts WHERE message LIKE '%quarantaine%'")" -ge 1 ] || fail "alerte absente"
docker compose exec -T pipeline sh -c 'ls /data/rejected/*corrupt-*.json'

step "5. Arrivée de deux mois : nouvelle version qualifiée puis promue"
atelier replay --count 2
atelier trigger
second=$(sql "SELECT model_version FROM pipeline_runs WHERE status = 'SUCCEEDED' ORDER BY id DESC LIMIT 1")
[ "$(sql "SELECT promoted FROM pipeline_runs WHERE model_version = '$second'")" = t ] || fail "v$second non promue"
wait_until 60 "rechargement de v$second par l'API" all_workers version_is "$second"
echo "Version servie : v$second (précédente v$first)"

step "6. Incident : MLflow indisponible"
docker compose stop mlflow
atelier replay
if atelier trigger; then fail "le pipeline a réussi sans MLflow"; fi
[ "$(sql "SELECT count(*) FROM alerts WHERE message LIKE '%MLflow injoignable%'")" -ge 1 ] || fail "alerte MLflow absente"
[ "$(status "$API/predict" -H 'content-type: application/json' -d "$EXAMPLE")" = 200 ] || fail "l'API a cessé de servir"
docker compose up -d --wait mlflow
atelier trigger  # le snapshot intégré pendant la panne est réentraîné

step "7. Retour arrière vers la version précédente"
docker compose exec -T pipeline python select_model.py --rollback --actor recette --reason "démonstration du retour arrière"
target=$(sql "SELECT to_version FROM model_events ORDER BY id DESC LIMIT 1")
wait_until 60 "retour de l'API à v$target" all_workers version_is "$target"
echo "Version servie : v$target"

step "8. Charge courte (Locust, 15 s, aucun échec toléré)"
docker compose run --rm --no-deps locust -f /mnt/locust/locustfile.py --host http://api:8000 \
  --headless -u 20 -r 10 -t 15s --only-summary

step "9. Traces et supervision"
for table in api_requests predictions feedback pipeline_runs model_events alerts; do
  count=$(sql "SELECT count(*) FROM $table")
  echo "$table : $count"
  [ "$count" -gt 0 ] || fail "table $table vide"
done
[ "$(sql "SELECT count(*) FROM api_requests WHERE status_code = 422 AND error IS NOT NULL")" -ge 1 ] || fail "erreurs non tracées"
curl -sf -u "admin:${GRAFANA_ADMIN_PASSWORD:-admin}" http://localhost:3000/api/datasources/uid/bikeshare-pg/health
curl -sf "http://localhost:3000/api/dashboards/uid/bikeshare-ops" >/dev/null || fail "dashboard absent"

printf '\nRecette de bout en bout réussie.\n'
