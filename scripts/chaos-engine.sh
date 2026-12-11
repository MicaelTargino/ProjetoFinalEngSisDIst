#!/usr/bin/env bash
# Teste de resiliência do motor (ADR-001 e ADR-004): com carga, mata uma
# instância do matching-engine com SIGKILL (sem aviso ao grupo) e mede:
#   - quanto tempo até as 6 partições terem dono de novo (meta: < 15 s);
#   - se, depois do teste, os invariantes valem (nada perdido nem duplicado).
#   make chaos-engine
source "$(dirname "$0")/lib.sh"
VICTIM=${VICTIM:-exchange-matching-engine-2}

echo "Teste de queda do motor"
[ "$(owned_partitions)" = "6" ] || { echo "as 6 partições precisam ter dono antes do teste"; exit 1; }

# Sem isso o Docker reinicia a vítima na hora (restart: unless-stopped) e o
# teste mediria a volta dela, não o failover para as outras duas.
docker update --restart=no "$VICTIM" >/dev/null
trap 'docker update --restart=unless-stopped "$VICTIM" >/dev/null' EXIT

background_load 50 70s
sleep 15

t0=$(now_ms)
docker kill "$VICTIM" >/dev/null
echo "  $VICTIM morto com SIGKILL; aguardando as outras instâncias assumirem..."
while [ "$(owned_partitions)" != "6" ]; do sleep 0.2; done
failover=$(( $(now_ms) - t0 ))
secs="$(( failover / 1000 )),$(( failover % 1000 / 100 ))"
[ "$failover" -lt 15000 ] && ok "as 6 partições têm dono de novo em ${secs} s (meta: < 15 s)" || fail "failover levou ${secs} s (meta: < 15 s)"

sleep 10
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
t2=$(now_ms)
docker start "$VICTIM" >/dev/null
until docker logs --since "$since" "$VICTIM" 2>&1 | grep -q "partição recebida" && [ "$(owned_partitions)" = "6" ]; do sleep 0.5; done
ok "$VICTIM voltou e recebeu partições de novo em $(( ($(now_ms) - t2) / 1000 )) s (cooperative sticky: as outras mantêm as suas)"

wait_k6
echo
verify || FAILED=1
exit $FAILED
