# Plano e resultados dos testes

Cada critério de sucesso do projeto tem um teste que o mede. Os resultados abaixo foram medidos em **10/12/2026**, com o ambiente completo (18 containers) num notebook com Docker Desktop no Windows (WSL2, 8 vCPUs, 16 GB). As saídas brutas estão em [`resultados/`](resultados/).

## 1. Plano

| Nível | O que valida | Como rodar | Onde roda |
| --- | --- | --- | --- |
| Unitário | Livro de ofertas, motor determinístico (replay, failover, seq, duplicatas), JWT, cache e fan-out de cotações | `make test` | CI (com `-race`) |
| Fuzz | O livro nunca fica cruzado (melhor compra < melhor venda) | `make fuzz` | CI (30 s) |
| Integração | Reserva ACID, idempotência, liquidação em lote, DLQ (PostgreSQL real); script Lua monotônico e Pub/Sub (Redis real) | `make test-integration` | CI (serviços postgres e redis) |
| Ponta a ponta | Fluxo completo pelo gateway; 600 ordens concorrentes mantêm os invariantes | `make smoke`, `make test-e2e` | CI (Compose completo) |
| Invariantes | Log x liquidação x cotação x carteiras (ADR-007) | `make verify` | CI e depois de cada teste abaixo |
| Experimento | Atualização perdida sem coordenação x arquitetura proposta | `make experiment` | Local |
| Carga | Vazão, latência da API, atraso da cotação, espera no motor | `make load RATE=... DURATION=...` | Local; CI roda 200/s por 30 s |
| Resiliência | Queda do motor com carga; partição de rede do Redis, do Kafka e do PostgreSQL | `make chaos-engine`, `make chaos-partition` | Local |

## 2. Critérios de sucesso

| Critério (README da Entrega 2) | Meta | Resultado | Situação |
| --- | --- | --- | --- |
| Zero atualizações perdidas | Preço final = recalculado do log | `make verify`: cotação = última negociação do log em todos os ativos, depois de cada teste | **Atingido** |
| Comparação com versão ingênua | Ingênua perde; proposta, zero | Ingênua: **2.802 de 3.000 perdidas (93%)**; `UPDATE` atômico: 0; proposta: 0 | **Atingido** |
| Saldo nunca negativo | 0 carteiras negativas | 0 em todos os testes; 200 ordens simultâneas sobre R$ 500 aceitam exatamente 50 | **Atingido** |
| Latência de execução | p95 < 100 ms | Aceite da ordem (`POST /api/orders` no k6): p95 575–864 ms a 100–200 ordens/s com disco real. Espera no motor: p95 102–187 ms. Ver seção 4 | **Não atingido** nesta máquina |
| Vazão | 2.000 ordens/s em 10 ativos | Disco real: satura em **~200 ordens/s**. PostgreSQL em memória: ver seção 4 | **Não atingido** |
| Atraso da cotação | p95 < 500 ms | **365–450 ms** a 100–200 ordens/s (disco real) | **Atingido** abaixo da saturação |
| Custo da consistência | Ativo volta a negociar em < 15 s; os outros não param | **14,0 s e 17,1 s** em duas rodadas até as 6 partições terem dono; os ativos das outras partições seguem negociando | **Parcial**: uma rodada dentro, outra fora |
| Partição de rede | Cotações disponíveis; ordens afetadas recusadas (503), nunca divergentes | Redis, Kafka e PostgreSQL isolados: comportamento esperado em todos (seção 5) | **Atingido** |

## 3. Experimento de atualização perdida (`make experiment`)

3.000 negociações, 50 clientes concorrentes, 3 réplicas do `naive-service` atrás do Kong. Cada negociação sobe o preço em 1 centavo.

| Abordagem | Aceitas | Preço final | Esperado | Perdidas |
| --- | --- | --- | --- | --- |
| Ler, calcular e gravar sem coordenação (`naive`) | 3.000 | 35.000.198 | 35.003.000 | **2.802 (93%)** |
| `UPDATE price = price + 1` (`atomic`) | 3.000 | 35.003.000 | 35.003.000 | 0 |
| Arquitetura proposta (dono único por ativo) | 18.709 negociações | = log | = log | **0** (`make verify`) |

O `atomic` também é correto, mas põe todas as escritas de todos os ativos numa linha do banco e não serve para o livro de ofertas, que casa várias ordens por vez (ADR-001).

## 4. Carga (`make load`)

O k6 roda dentro da rede do Compose. Três cenários ao mesmo tempo:
- ordens a taxa constante, de 2.000 usuários (`trader0001`–`trader2000`), em 10 ativos, com preços em ±0,5% do centro para cruzarem;
- leituras de cotação a 100/s;
- 20 clientes WebSocket.

As métricas internas vêm do Prometheus, na janela do teste.

### 4.1 Disco real (configuração padrão, `synchronous_commit=on`)

| Pedido (ordens/s) | Aceitas/s | `POST /api/orders` p50 / p95 | Cotação p95 (Prometheus) | Espera no motor p95 |
| --- | --- | --- | --- | --- |
| 50 | 39* | 55 ms / 3.543 ms* | 500 ms | 367 ms |
| 100 | 99 | 137 ms / 575 ms | **365 ms** | 187 ms |
| 150 | 117* | 818 ms / 2.336 ms* | 1.229 ms | 226 ms |
| 200 | **188** | 277 ms / 864 ms | **449 ms** | 102 ms |
| 300 | 210 (saturado) | 1.007 ms / 2.200 ms | 818 ms | 154 ms |

\* Rodadas afetadas por picos de CPU de outros processos da máquina, que é compartilhada (ver 4.3). A tendência é clara: o sistema satura perto de **200 ordens/s**.

### 4.2 PostgreSQL em memória (`make up-bench`: tmpfs, sem `fsync`)

Objetivo: tirar o disco da equação e ver até onde a arquitetura vai. **Resultado: inconclusivo nesta máquina.** Na única rodada completa (200 ordens/s), o host estava saturado:
- load average perto de 60;
- pressão de CPU de 82% (`/proc/pressure/cpu`);
- ~500 MB de memória livre na VM do Docker.

Sem o `fsync`, o PostgreSQL passou a disputar CPU (250% num núcleo de 8). As reservas estouraram o prazo de 3 s, e o `order-service` respondeu **503 em 2.315 ordens** (motivo `database`). Só 177 ordens foram aceitas, com p95 de 6,0 s.

A rodada de 400 ordens/s chegou ao fim, mas o resumo em texto se perdeu quando a varredura foi interrompida. Os números saem do JSON do k6 ([`k6-memoria-400rps.json`](resultados/k6-memoria-400rps.json)):
- 3.067 ordens aceitas e 677 recusadas;
- p95 de 4,2 s;
- 9.146 iterações descartadas porque o k6 ficou sem usuários virtuais livres. As requisições não terminavam a tempo.

Esses números não medem a arquitetura, e por isso não os usamos. O que a rodada mostra é que, nesta máquina, tirar o `fsync` só desloca o gargalo para a CPU compartilhada. A varredura foi interrompida (saídas em [`resultados/varredura-bench-memoria.txt`](resultados/varredura-bench-memoria.txt) e nos JSONs `k6-memoria-*`). Repetir `make up-bench` numa máquina dedicada é o primeiro passo para medir o teto real.

### 4.3 Onde está o gargalo

1. **O `fsync` do disco.** `pg_test_fsync` no volume do PostgreSQL mede **17 ms por `fdatasync`** (~60 por segundo). Cada ordem aceita é um `COMMIT` que espera o `fsync` do WAL. Durante a carga, as conexões ficavam em `LWLock:WALWrite` e `IO:WALSync`. Em servidor, com SSD NVMe, o `fsync` custa de 0,05 a 0,5 ms.
2. **CPU compartilhada.** Durante os testes, a VM do Docker mostrou pressão de CPU de 38 a 62% (`/proc/pressure/cpu`, médias de 10 s a 5 min): outros containers e o Windows disputam os mesmos 8 vCPUs. Um `pgbench` trivial (UPDATE + INSERT, 8 clientes) ficou entre 740 e 970 transações/s, com 8 a 11 ms de latência.
3. **Não é a arquitetura.** O motor espera pouco (p95 100–230 ms com a fila cheia) e o lag dos consumidores zera logo depois de cada rodada. A fila se forma antes, no `COMMIT` da reserva.

**Conclusão:** a meta de 2.000 ordens/s não foi atingida **nesta máquina**. Os resultados apontam o disco do banco como limite, e não o desenho. Para chegar lá, os próximos passos seriam:
- disco com `fsync` rápido;
- *group commit* na aplicação, juntando várias ordens por transação;
- PgBouncer para segurar as conexões;
- mais partições para o motor.

## 5. Resiliência

### 5.1 Queda do motor (`make chaos-engine`)

Com carga de 50 ordens/s, `docker kill` (SIGKILL, sem aviso ao grupo) em `matching-engine-2`, com a política de restart desligada durante o teste. Duas rodadas ([1ª](resultados/chaos-engine.txt), [2ª](resultados/chaos-engine-replay.txt)):

| Medida | 1ª rodada | 2ª rodada |
| --- | --- | --- |
| Tempo até as 6 partições terem dono de novo (meta: < 15 s) | **14,0 s** | **17,1 s** (falhou) |
| Volta da instância: recebe partições de novo | 8 s | 9 s |
| Invariantes depois do teste (`make verify`) | **Todos valem** (18.709 negociações) | **Todos valem** (822 negociações, ambiente recriado) |

O tempo tem uma parte fixa e uma variável:
- **Fixa:** 6 s de *session timeout*, o mínimo que o broker aceita por padrão (`group.min.session.timeout.ms`), até ele declarar a instância morta.
- **Variável:** o rebalance cooperativo, que faz duas rodadas e depende de cada instância terminar o lote que está processando. Numa máquina com a CPU disputada, essa parte passou de 8 para 11 s.
- **Medição:** cerca de 1 s de granularidade.

**A meta não está garantida.** Para garanti-la, o próximo passo é baixar o *session timeout* do broker para 3 s, o que encurta a parte fixa.

Com *cooperative sticky*, as instâncias que já tinham partições continuam processando durante os dois rebalances (da queda e da volta).

**Replay (ADR-004).** Na 2ª rodada, o motor registrou a duração do replay de cada partição recebida (log `replay concluído`). As 252 ordens da partição 4 foram relidas em **0,11 s** (`matching-engine-1`, na queda) e em **0,20 s** (`matching-engine-2`, na volta). O replay é uma parte pequena do failover. O tempo vai crescer com o log, e é por isso que snapshots continuam como próximo passo.

### 5.2 Partições de rede (`make chaos-partition`)

Cada dependência é desconectada da rede do Compose (`docker network disconnect`): o processo continua vivo, mas inalcançável.

| Isolado | Esperado (ADR) | Observado |
| --- | --- | --- |
| Redis | AP: cotação continua (ADR-002) | `GET /api/quotes` → **200**, `X-Quote-Source: local-cache`, `X-Quote-Stale: true`. Ordens aceitas normalmente. Ao voltar, a visão alcança o log em **362 ms**, inclusive a negociação feita durante a partição |
| Kafka | Ordens esperam no outbox; acima do limite, 503 (ADR-001/003) | Com limite 200: **210 aceitas** e guardadas no outbox, **190 recusadas com 503**. Ao voltar, outbox vazio em **5,1 s**; nenhuma ordem perdida |
| PostgreSQL | CP: ordem recusada (ADR-003) | Ordem → **503** em até 3 s; cotações continuam **200**; ao voltar, ordens aceitas de novo |

Depois das três partições, `make verify`: **todos os invariantes valem** (18.711 negociações).

## 6. Integração e ponta a ponta

| Teste | Resultado |
| --- | --- |
| Unitários (`make test`, com `-race`) | auth, engine, orderbook e quotes passam |
| `TestConcurrentReservationsNeverOverspend` | 200 ordens simultâneas, R$ 500 de saldo: exatamente 50 aceitas |
| `TestIdempotencyKeyReservesOnce` | 20 requisições com a mesma chave: uma ordem, uma reserva |
| `TestSettlementIsCorrectAndIdempotent`, `TestSettleBatchCountsEachTradeOnce` | Saldos corretos (inclusive a devolução da diferença de preço); repetição sem efeito |
| `TestPoisonTradeGoesToDeadLetter` | Negociação impossível vai para a DLQ, sem liquidação parcial |
| `TestApplyScriptIsMonotonicAndPublishes`, `TestConcurrentApplyKeepsHighestSeq` | Fora de ordem e duplicata ignoradas; publica só o que mudou |
| `TestConcurrentOrdersKeepInvariants` (e2e) | 600 ordens por 30 clientes concorrentes: 600 aceitas, 381 negociações, invariantes OK |
| `make smoke` | Token, 401 sem token, 202, 200 na repetição, FILLED, cotação, 404 para ordem de outro usuário |

## 7. Defeitos encontrados pelos testes

| Defeito | Como apareceu | Correção |
| --- | --- | --- |
| Log do Kafka fora do volume (vinha da Entrega 2) | Depois de recriar o container, todas as negociações novas eram ignoradas pelo Redis como "antigas": o log tinha recomeçado do zero | `KAFKA_LOG_DIRS=/var/lib/kafka/data` |
| Liquidação com uma transação por negociação | Teste de carga: mais de 7.000 negociações de atraso na liquidação | Liquidação em lote (ADR-006) |
| Negociação impossível travava a partição | O próprio teste de integração criou uma; o consumidor tentou para sempre | Retry + DLQ (ADR-006) |
| Healthcheck do Kafka e do Kong a cada 5 s | O Kafka aparecia entre 130% e 240% de CPU no `docker stats`; cada checagem do Kafka abre uma JVM nova, que disputa CPU com o sistema medido | Checagem a cada 30 s depois de saudável (a cada 2–3 s só durante a subida) |
| Ordem pendurada sem banco | Na partição do PostgreSQL, a requisição esperaria o timeout do Kong (60 s) | Prazo de 3 s por requisição no `order-service` |
| Teste de carga concentrado em 20 usuários | Toda ordem disputava a mesma linha de carteira; o teste media contenção de lock | 2.000 usuários de carga |
