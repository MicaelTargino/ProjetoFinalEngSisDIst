# Funções comuns dos testes de resiliência (scripts/chaos-*.sh).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
NET=exchange_default
GW=http://localhost:8000

now_ms() { date +%s%3N; }
ok()   { echo "  [OK]    $*"; }
fail() { echo "  [FALHA] $*"; FAILED=1; }
FAILED=0

token() {
  curl -s -X POST "$GW/api/auth/token" -H 'Content-Type: application/json' \
    -d "{\"user_id\":\"$1\",\"password\":\"${DEMO_PASSWORD:-demo}\"}" |
    python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])'
}

# order TOKEN SYMBOL SIDE PRICE QTY -> imprime o código HTTP
order() {
  curl -s -o /dev/null -w '%{http_code}' -X POST "$GW/api/orders" \
    -H "Authorization: Bearer $1" -H "Idempotency-Key: chaos-$RANDOM$RANDOM$RANDOM" \
    -H 'Content-Type: application/json' \
    -d "{\"symbol\":\"$2\",\"side\":\"$3\",\"price\":$4,\"qty\":$5}"
}

# Carga de fundo com o k6 (taxa baixa) enquanto a falha acontece.
background_load() { # RATE DURATION
  docker run -d --rm --network "$NET" -v "$PWD/loadtest:/scripts:ro" -v /tmp:/results \
    -e RATE="$1" -e DURATION="$2" -e QUOTE_RATE=20 grafana/k6:0.54.0 run --quiet /scripts/orders.js >/dev/null
}

wait_k6() { while docker ps --format '{{.Image}}' | grep -q grafana/k6; do sleep 1; done; }

# Soma de engine_owned_partitions nas réplicas vivas, lida direto de cada uma
# (o Prometheus só coleta a cada 5 s, grosso demais para medir o failover).
owned_partitions() {
  docker run --rm --network "$NET" curlimages/curl:8.11.0 sh -c '
    total=0
    for i in 1 2 3; do
      v=$(curl -s -m 1 http://exchange-matching-engine-$i:8080/metrics | awk "/^engine_owned_partitions /{print \$2}")
      total=$((total + ${v:-0}))
    done
    echo $total'
}

# Espera os consumidores (motor, liquidação e cotação) alcançarem o fim dos
# tópicos, para o verificador comparar estados finais.
wait_caught_up() {
  for _ in $(seq 1 60); do
    lag=$(docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
      --describe --all-groups 2>/dev/null | awk '$6 ~ /^[0-9]+$/ {s += $6} END {print s + 0}')
    [ "$lag" = 0 ] && return 0
    sleep 2
  done
  echo "  consumidores ainda atrasados (lag $lag)"
}

verify() {
  wait_caught_up
  docker build -q --build-arg SERVICE=verify -t exchange-verify . >/dev/null
  docker run --rm --network "$NET" \
    -e DATABASE_URL="postgres://exchange:${POSTGRES_PASSWORD:-exchange}@postgres:5432/exchange" \
    -e REDIS_ADDR=redis:6379 -e KAFKA_BROKERS=kafka:9092 exchange-verify
}
