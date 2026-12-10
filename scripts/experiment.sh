#!/usr/bin/env bash
# Experimento comparativo (critério de sucesso "comparação com versão ingênua"):
# o mesmo volume de negociações concorrentes em três abordagens.
#   make experiment            (N=3000 por padrão)
source "$(dirname "$0")/lib.sh"
N=${N:-3000}
VUS=${VUS:-50}

run_naive() { # MODE
  docker run --rm --network "$NET" -v "$PWD/loadtest:/scripts:ro" -e MODE="$1" -e N="$N" -e VUS="$VUS" \
    grafana/k6:0.54.0 run --quiet /scripts/naive.js 2>&1 | grep -o 'RESULTADO.*' | sed 's/"$//'
}

echo "Experimento de atualização perdida: $N negociações, $VUS clientes concorrentes, 3 réplicas"
echo "  $(run_naive naive)"
echo "  $(run_naive atomic)"

# Arquitetura proposta: as mesmas negociações passam pelo motor (dono único
# por ativo). O verificador recalcula o preço a partir do log de eventos.
echo "  arquitetura proposta: ver 'make verify' (preço do Redis = última negociação do log, seq sem lacunas)"
