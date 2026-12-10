#!/usr/bin/env bash
# Roda o k6 dentro da rede do Compose e, ao final, consulta o Prometheus para
# as métricas internas (propagação da cotação, espera no motor).
#   scripts/loadtest.sh [RATE] [DURATION]
set -euo pipefail
cd "$(dirname "$0")/.."
RATE=${1:-2000}
DURATION=${2:-60s}
NET=exchange_default
JWT_SECRET=$(grep -E '^JWT_SECRET=' .env | cut -d= -f2-)
mkdir -p docs/resultados

start=$(date +%s)
docker run --rm --network "$NET" -u "$(id -u):$(id -g)" \
  -v "$PWD/loadtest:/scripts:ro" -v "$PWD/docs/resultados:/results" \
  -e RATE="$RATE" -e DURATION="$DURATION" -e JWT_SECRET="$JWT_SECRET" \
  grafana/k6:0.54.0 run --quiet /scripts/orders.js || true
end=$(date +%s)
window=$(( end - start ))

prom() {
  curl -s --get "http://localhost:9090/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$end" |
    python3 -c 'import sys,json; r=json.load(sys.stdin)["data"]["result"]; print(round(float(r[0]["value"][1])*1000,1) if r else "sem dados")'
}
sleep 6 # último scrape do Prometheus
echo "Métricas internas na janela do teste (${window}s):"
echo "  propagação da cotação p95 (ms): $(prom "histogram_quantile(0.95, sum by (le) (increase(quote_propagation_seconds_bucket[${window}s])))")"
echo "  propagação da cotação p99 (ms): $(prom "histogram_quantile(0.99, sum by (le) (increase(quote_propagation_seconds_bucket[${window}s])))")"
echo "  espera no motor p95 (ms):       $(prom "histogram_quantile(0.95, sum by (le) (increase(engine_order_wait_seconds_bucket[${window}s])))")"
echo "  latência no Kong p95 (ms):      $(prom "histogram_quantile(0.95, sum by (le) (increase(kong_request_latency_ms_bucket{service=\"orders\"}[${window}s])))" | awk '{ if ($1+0==$1) print $1/1000; else print $0 }')"
