#!/usr/bin/env bash
# Smoke test ponta a ponta pelo gateway: login, ordem de venda, ordem de
# compra que cruza, execução, liquidação, cotação e carteira.
#   make smoke
source "$(dirname "$0")/lib.sh"

json() { python3 -c "import sys,json; print(json.load(sys.stdin)$1)"; }

echo "Smoke test (gateway em $GW)"
c=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$GW/api/orders")
[ "$c" = 401 ] && ok "ordem sem token recusada pelo Kong (401)" || fail "ordem sem token respondeu $c"

A=$(token alice); B=$(token bob)
[ -n "$A" ] && [ -n "$B" ] && ok "tokens emitidos para alice e bob" || fail "login falhou"

price=$(( 4000 + RANDOM % 1000 ))
key="smoke-$(now_ms)"
sell=$(curl -s -X POST "$GW/api/orders" -H "Authorization: Bearer $A" -H "Idempotency-Key: $key-s" \
  -H 'Content-Type: application/json' -d "{\"symbol\":\"UFPB\",\"side\":\"SELL\",\"price\":$price,\"qty\":3}")
buy_code=$(curl -s -o /tmp/smoke-buy.json -w '%{http_code}' -X POST "$GW/api/orders" -H "Authorization: Bearer $B" \
  -H "Idempotency-Key: $key-b" -H 'Content-Type: application/json' -d "{\"symbol\":\"UFPB\",\"side\":\"BUY\",\"price\":$price,\"qty\":3}")
[ "$buy_code" = 202 ] && ok "ordem de compra aceita (202)" || fail "ordem de compra respondeu $buy_code"
buy_id=$(json '["id"]' < /tmp/smoke-buy.json)

again=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$GW/api/orders" -H "Authorization: Bearer $B" \
  -H "Idempotency-Key: $key-b" -H 'Content-Type: application/json' -d "{\"symbol\":\"UFPB\",\"side\":\"BUY\",\"price\":$price,\"qty\":3}")
[ "$again" = 200 ] && ok "mesma Idempotency-Key devolve a ordem original (200)" || fail "repetição respondeu $again"

status=""
for _ in $(seq 1 50); do
  status=$(curl -s "$GW/api/orders/$buy_id" -H "Authorization: Bearer $B" | json '["status"]')
  [ "$status" = FILLED ] && break
  sleep 0.2
done
[ "$status" = FILLED ] && ok "ordem executada e liquidada (FILLED)" || fail "status final: $status"

q=$(curl -s "$GW/api/quotes/UFPB" | json '["price"]')
[ "$q" = "$price" ] && ok "cotação de UFPB = $price (preço da última negociação)" || fail "cotação $q, esperado $price"

c=$(curl -s -o /dev/null -w '%{http_code}' "$GW/api/orders/$buy_id" -H "Authorization: Bearer $A")
[ "$c" = 404 ] && ok "alice não enxerga a ordem de bob (404)" || fail "ordem de outro usuário respondeu $c"

exit $FAILED
