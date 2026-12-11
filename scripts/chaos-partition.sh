#!/usr/bin/env bash
# Testes de partição de rede (CAP na prática). Cada componente é isolado da
# rede com "docker network disconnect" (os processos continuam vivos, só não
# se alcançam), e o script confere o comportamento escolhido em cada ADR:
#
#   Redis isolado     -> cotação continua respondendo 200, marcada como
#                        desatualizada (AP, ADR-002); ordens seguem normais.
#   Kafka isolado     -> ordens seguem aceitas e esperam no outbox; acima do
#                        limite, 503 (load shedding, ADR-001/003). Ao voltar, o
#                        outbox esvazia e as negociações acontecem.
#   PostgreSQL isolado-> ordens recusadas com 503 (CP: sem saldo garantido não
#                        se aceita ordem); cotações continuam no ar.
#   make chaos-partition
source "$(dirname "$0")/lib.sh"

isolate() { docker network disconnect "$NET" "$1"; }
restore() { docker network connect --alias "$2" "$NET" "$1"; }
header() { curl -s -D - -o /dev/null "$GW/api/quotes/$1" | tr -d '\r' | awk -F': ' -v h="$2" 'tolower($1)==tolower(h){print $2}'; }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

A=$(token alice)
B=$(token bob)
# UFPB é o ativo da demonstração: fora do teste de carga, o livro dele não
# tem ordens de terceiros, então o preço da negociação é previsível.
p1=$(( 5000 + RANDOM % 1000 )); p2=$(( p1 + 1 ))
order "$A" UFPB SELL $p1 1 >/dev/null; order "$B" UFPB BUY $p1 1 >/dev/null; sleep 2

echo "1. Redis isolado (cotações são AP)"
isolate exchange-redis-1
sleep 1
c=$(code "$GW/api/quotes/UFPB"); stale=$(header UFPB X-Quote-Stale); src=$(header UFPB X-Quote-Source)
[ "$c" = 200 ] && [ "$stale" = true ] && ok "GET /api/quotes/UFPB -> $c, X-Quote-Source: $src, X-Quote-Stale: $stale" || fail "cotação respondeu $c (stale=$stale)"
c=$(order "$A" UFPB SELL $p2 1)
[ "$c" = 202 ] && ok "ordem aceita com o Redis fora ($c)" || fail "ordem respondeu $c"
order "$B" UFPB BUY $p2 1 >/dev/null
sleep 3
restore exchange-redis-1 redis
t0=$(now_ms)
for _ in $(seq 1 150); do
  [ "$(header UFPB X-Quote-Source)" = redis ] && curl -s "$GW/api/quotes/UFPB" | grep -q "\"price\":$p2," && break
  sleep 0.2
done
curl -s "$GW/api/quotes/UFPB" | grep -q "\"price\":$p2," &&
  ok "Redis de volta: a visão alcançou o log (inclui a negociação feita durante a partição) em $(( $(now_ms) - t0 )) ms" ||
  fail "a cotação não alcançou a negociação feita durante a partição"

echo "2. Kafka isolado (ordens esperam no outbox; acima do limite, 503)"
LIMIT=200
MAX_OUTBOX_BACKLOG=$LIMIT docker compose up -d --wait order-service >/dev/null 2>&1
isolate exchange-kafka-1
accepted=0; shed=0
for i in $(seq 1 400); do
  c=$(order "$A" ETH SELL 1900000 1)
  [ "$c" = 202 ] && accepted=$((accepted + 1))
  [ "$c" = 503 ] && shed=$((shed + 1))
done
backlog=$(docker compose exec -T postgres psql -U exchange -At -c "select count(*) from outbox")
[ "$accepted" -gt 0 ] && ok "$accepted ordens aceitas com o Kafka fora (ficaram no outbox: $backlog)" || fail "nenhuma ordem aceita"
[ "$shed" -gt 0 ] && ok "$shed ordens recusadas com 503 depois que o outbox passou de $LIMIT (load shedding)" || fail "load shedding não atuou"
restore exchange-kafka-1 kafka
t0=$(now_ms)
for _ in $(seq 1 120); do
  [ "$(docker compose exec -T postgres psql -U exchange -At -c 'select count(*) from outbox')" = 0 ] && break
  sleep 0.5
done
left=$(docker compose exec -T postgres psql -U exchange -At -c 'select count(*) from outbox')
[ "$left" = 0 ] && ok "Kafka de volta: outbox esvaziado em $(( $(now_ms) - t0 )) ms" || fail "outbox ainda com $left eventos"
docker compose up -d --wait order-service >/dev/null 2>&1 # volta o limite padrão

echo "3. PostgreSQL isolado (ordens são CP)"
isolate exchange-postgres-1
sleep 1
c=$(order "$A" SOL SELL 90000 1)
[ "$c" = 503 ] && ok "ordem recusada com 503 (sem banco não há saldo garantido)" || fail "ordem respondeu $c"
c=$(code "$GW/api/quotes/UFPB")
[ "$c" = 200 ] && ok "cotações continuam no ar ($c)" || fail "cotação respondeu $c"
restore exchange-postgres-1 postgres
sleep 3
c=$(order "$A" SOL SELL 90000 1)
[ "$c" = 202 ] && ok "banco de volta: ordens aceitas de novo" || fail "depois da volta a ordem respondeu $c"

sleep 5
echo
verify || FAILED=1
exit $FAILED
