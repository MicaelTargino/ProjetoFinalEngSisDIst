# Projeto 03: Documentação final

**Plataforma de Negociação de Ativos.** Engenharia de Sistemas Distribuídos, 2026.2. Entrega de 11/12/2026.

# 1. Itens desta entrega

| Item do Projeto 03 / checklist final | Onde está |
| --- | --- |
| Repositório com código funcional e testes | `cmd/` (4 serviços e o verificador), `internal/`, `test/e2e/`. Seção 4 |
| README final com instruções de execução completas | [README.md](../README.md) |
| Diagrama C4 (níveis 1 e 2) atualizado | Seção 3 · `docs/architecture/` |
| ADRs completos | 8 ADRs, seção 5 · `docs/adr/` |
| Trade-offs documentados com justificativas | [TRADE-OFFS.md](TRADE-OFFS.md) |
| Plano e resultados de testes (carga, resiliência, integração) | [TESTES.md](TESTES.md) e `docs/resultados/` |
| Docker Compose para execução local | `docker-compose.yml` e `compose/` (18 containers) |
| Histórico de commits de todos os integrantes | Seção 9 |
| Apresentação presencial (12 a 15 min, todos) | Roteiro na seção 8 |
| Declaração de uso de IA (obrigatória) | Seção 10 e README |

# 2. O que mudou desde a Entrega 2

A Entrega 2 tinha a arquitetura, o ambiente e o livro de ofertas. Na Entrega 3, os quatro serviços foram implementados e o sistema foi testado sob carga e sob falhas:

- **Order Service**: reserva ACID, outbox, relay, liquidação em lote com DLQ, load shedding, emissor de JWT de demonstração.
- **Matching Engine**: consumer group, replay determinístico ao receber uma partição, publicação antes do commit.
- **Quote Service**: projeção no Redis com script Lua, Pub/Sub, REST, WebSocket com *backpressure*, cache local.
- **Naive Service**: grupo de controle do experimento.
- **Verificador de invariantes** e testes de integração, ponta a ponta, carga e caos.
- **CI**: integração com bancos reais, ambiente completo no CI, scan das imagens e SBOM.
- **Três ADRs novos** (006 a 008) e os ADRs 001 a 005 com os resultados medidos.

Os testes encontraram seis defeitos, todos corrigidos (TESTES.md, seção 7). O mais grave vinha da Entrega 2: o log do Kafka, que é a fonte da verdade do motor, não estava no volume persistente.

# 3. Arquitetura

## 3.1 C4 nível 1: contexto

![C4 nível 1](architecture/c4-context.svg)

## 3.2 C4 nível 2: containers

![C4 nível 2](architecture/c4-containers.svg)

| Container | Réplicas | Responsabilidade | Estado |
| --- | --- | --- | --- |
| API Gateway (Kong 3.8) | 1 | Valida JWT, rate limit, `X-Request-ID`, métricas | Sem estado |
| Order Service (Go) | 2 | Ordens, reserva, outbox, relay, liquidação, emissão de token | Sem estado (PostgreSQL) |
| Matching Engine (Go) | 3 | Casa as ordens das partições que possui | Livro em memória, reconstruído do log |
| Quote Service (Go) | 2 | Visão de cotações, REST e WebSocket | Cache local descartável |
| Naive Service (Go) | 3 | Grupo de controle | Sem estado |
| PostgreSQL 16 | 1 | Carteiras, ordens, outbox, liquidação, DLQ | Fonte da verdade dos saldos |
| Kafka 3.8 (KRaft) | 1 | `orders` e `trades`, 6 partições, chave = ativo | Fonte da verdade do motor |
| Redis 7.4 | 1 | Visão materializada e Pub/Sub | Derivado |
| Prometheus, Grafana, Jaeger | 1 cada | Métricas e dashboard provisionado | — |

## 3.3 Fluxo de uma ordem e failover

![Fluxo de uma ordem](architecture/seq-order-flow.svg)

![Failover do motor](architecture/seq-failover.svg)

# 4. Implementação

| Componente | Arquivos | Mecanismo central |
| --- | --- | --- |
| Reserva e outbox | `internal/orders/store.go` | `UPDATE ... WHERE available >= x` e `INSERT` no outbox na mesma transação; `ON CONFLICT` na chave de idempotência |
| Relay | `internal/orders/relay.go` | `SELECT ... FOR UPDATE SKIP LOCKED`, publica, apaga; a cada 20 ms |
| Liquidação | `internal/orders/store.go`, `relay.go` | Lote por poll, efeitos somados e gravados em ordem fixa, `settled_trades` como deduplicação, DLQ para erro permanente (ADR-006) |
| API de ordens | `internal/orders/api.go` | JWT validado de novo (Zero Trust), `Idempotency-Key` obrigatória, 503 acima de `MAX_OUTBOX_BACKLOG`, prazo de 3 s por requisição |
| Motor | `internal/engine/`, `cmd/matching-engine/` | `AdjustFetchOffsetsFn` guarda o offset confirmado e manda reler do início; replay silencioso até ele; publica antes de confirmar; IDs `p<partição>-o<offset>-<n>` |
| Cotações | `internal/quotes/` | Script Lua compara o seq, grava e publica no Pub/Sub; cache local com a mesma regra; WebSocket com buffer de 64 e desconexão de cliente lento |
| Grupo de controle | `internal/naive/` | Ler, esperar 2 ms, gravar (naive) x `UPDATE price = price + 1` (atomic) |
| Plataforma | `internal/platform/`, `internal/kafkax/`, `internal/auth/` | Métricas RED por rota, healthcheck pelo próprio binário (imagem distroless), desligamento gracioso, consumidor com `BlockRebalanceOnPoll` |
| Verificador | `cmd/verify/` | Lê o tópico `trades` inteiro e confere contra PostgreSQL e Redis (ADR-007) |

## 4.1 Padrões arquiteturais aplicados

| Padrão (seção 5 da definição) | Área | Onde |
| --- | --- | --- |
| Database Sharding + Consistent Hashing | Escalabilidade | Tópico `orders` particionado pelo hash do ativo |
| Queues, PubSub e Messaging Fanout | Escalabilidade | Kafka; Pub/Sub do Redis para as réplicas do Quote Service |
| Stateless, Stateful e Imutabilidade | Escalabilidade | Serviços sem estado; motor com estado derivado de log imutável; imagens imutáveis |
| Load Balancing | Escalabilidade | Kong e DNS do Docker entre as réplicas |
| Strong vs Eventual Consistency | Confiabilidade | Forte nas ordens e saldos; eventual nas cotações |
| ACID | Confiabilidade | Reserva atômica com `CHECK (available >= 0)` |
| Transactional Outbox | Confiabilidade | Ordem, reserva e evento na mesma transação |
| Event Sourcing | Confiabilidade | Livro reconstruído por replay do tópico `orders` |
| Event Driven Architecture | Confiabilidade | Liquidação e cotações reagem a `trades` |
| Retry Pattern e DLQ | Confiabilidade | Liquidação: nova tentativa para erro transitório, `settlement_dlq` para permanente |
| CQRS + Materialized View | Desempenho | Escrita no motor, leitura na visão do Redis |
| Caching de dados | Desempenho | Cache local do Quote Service |
| Rate Limit / Throttling + Load Shedding | Desempenho | Rate limit no Kong; 503 com o outbox cheio; desconexão de cliente WebSocket lento |
| API Gateway + JWT + Zero Trust | Segurança | JWT validado no Kong e no serviço |
| DevSecOps / Supply Chain | Segurança | govulncheck, Trivy (repositório e imagens), SBOM, imagens distroless não-root |
| Esteira de build e deployment | Deployment | GitHub Actions: testes, integração, ambiente completo, carga curta, segurança |

# 5. Architecture Decision Records

| ADR | Decisão | Status |
| --- | --- | --- |
| [001](adr/0001-dono-unico-por-ativo.md) | Um único dono por ativo para executar ordens (CP na escrita) | Validado |
| [002](adr/0002-cotacoes-eventualmente-consistentes.md) | Cotações com consistência eventual via CQRS (AP na leitura) | Validado |
| [003](adr/0003-reserva-acid-e-outbox.md) | Reserva de saldo ACID e Transactional Outbox | Validado |
| [004](adr/0004-replay-deterministico.md) | Estado do motor reconstruído por replay determinístico | Validado |
| [005](adr/0005-stack-go-kafka-kong.md) | Stack tecnológico (revisado: Go 1.26, sem Toxiproxy, sem OIDC) | Revisado |
| [006](adr/0006-liquidacao-em-lote-com-dlq.md) | Liquidação em lote, idempotente, com DLQ | Novo |
| [007](adr/0007-validacao-por-invariantes-e-caos.md) | Validação por invariantes e por falhas reais de rede | Novo |
| [008](adr/0008-supply-chain-e-pipeline.md) | Segurança da cadeia de entrega (DevSecOps) | Novo |

# 6. Testes e resultados

Resumo. O plano completo, os números e os defeitos encontrados estão em [TESTES.md](TESTES.md).

| Critério | Meta | Resultado |
| --- | --- | --- |
| Zero atualizações perdidas | = log | **Atingido** (`make verify` depois de cada teste) |
| Versão ingênua x proposta | ingênua perde, proposta não | **Atingido**: 2.802 de 3.000 perdidas (93%) x 0 |
| Saldo nunca negativo | 0 | **Atingido** |
| Atraso da cotação | p95 < 500 ms | **Atingido** abaixo da saturação (365–450 ms) |
| Failover do motor | < 15 s | **Parcial**: 14,0 s e 17,1 s em duas rodadas |
| Partição de rede | AP nas cotações, CP nas ordens | **Atingido** (Redis, Kafka e PostgreSQL) |
| Vazão | 2.000 ordens/s | **Não atingido**: ~200/s com disco real; ver TESTES.md, seção 4 |
| Latência de aceite | p95 < 100 ms | **Não atingido** nesta máquina (gargalo: `fsync` do banco) |

# 7. Trade-offs

Os principais estão abaixo; a lista completa, com o custo de cada escolha, está em [TRADE-OFFS.md](TRADE-OFFS.md).

1. **CP nas ordens, AP nas cotações.** Dinheiro errado é inaceitável; cotação atrasada alguns milissegundos é tolerável.
2. **Dono único por ativo.** Zero atualização perdida sem locks. Custo: 14 a 17 s sem execução para os ativos da partição do motor que cai, e um ativo não escala além de uma goroutine.
3. **Replay em vez de snapshot.** Sem banco no caminho crítico do motor. Custo: o replay cresce com o log.
4. **Durabilidade x vazão.** Cada ordem aceita espera um `fsync`. Na máquina de testes, isso limita a vazão a ~200 ordens/s. Não desligamos a durabilidade: ela só foi desligada para medir a arquitetura isolada do disco.
5. **Dívidas assumidas:** emissor JWT de demonstração em vez de OIDC, segredos em `.env` em vez de cofre, 1 broker Kafka, imagens sem assinatura.

# 8. Roteiro da apresentação (15 minutos)

| Tempo | Quem | Conteúdo | Demo / apoio |
| --- | --- | --- | --- |
| 0:00–2:30 | Georgiana Maria | Problema (preço muda a cada negociação, várias réplicas), CAP e a divisão CP/AP, C4 atualizado, o que mudou desde a Entrega 2 | Seções 2 e 3 |
| 2:30–6:00 | Vitor Reis | Motor determinístico e replay (ADR-004); experimento naive x atomic: **93% de atualizações perdidas** sem coordenação | `make experiment` (gravado); `internal/engine` |
| 6:00–9:30 | Túlio Neiva | Reserva ACID, outbox e idempotência; liquidação em lote e DLQ (ADR-006); partição do Kafka e do PostgreSQL: 503 em vez de divergência | `make smoke` ao vivo; `make chaos-partition` (gravado) |
| 9:30–13:00 | Micael Targino | Cotações AP: Redis isolado continua respondendo; teste de carga (curva, gargalo no `fsync`); Grafana; CI com scan e SBOM | Grafana ao vivo; `docs/resultados/`; aba Actions |
| 13:00–14:30 | Georgiana Maria | Queda do motor (14–17 s, invariantes OK; meta de 15 s não garantida); trade-offs; lições aprendidas e próximos passos | `make chaos-engine` (gravado); seção 9 |

Reserva de 30 s para perguntas dentro do limite de 15 minutos.

**Preparação:** subir o ambiente antes da aula (`make up-app` leva alguns minutos) e rodar `make smoke` para aquecer. Os testes de caos e o experimento levam de 1 a 3 minutos cada: gravar em vídeo antes e mostrar a saída ao vivo só se sobrar tempo.

# 9. Lições aprendidas

1. **Teste com falha real encontra o que o desenho esconde.** O log do Kafka fora do volume passou pela Entrega 2 inteira. Só apareceu quando um teste recriou o container e o verificador comparou o log com o Redis.
2. **O gargalo raramente está onde se espera.** Esperávamos o motor; foi o `fsync` do banco. Medir cada etapa (aceite, espera no motor, propagação) mostrou isso em minutos.
3. **Carga sintética mal desenhada mede outra coisa.** Com 20 usuários, o teste media contenção de lock numa linha de carteira, não o sistema.
4. **Consumidor sem DLQ é uma bomba-relógio.** Uma única mensagem venenosa parou uma partição inteira de liquidação.
5. **Exactly-once na prática é at-least-once com determinismo e consumidores idempotentes.** Os IDs determinísticos do motor fizeram a republicação depois do `SIGKILL` ser inofensiva.
6. **Até o healthcheck custa.** A checagem do Kafka abria uma JVM nova a cada 5 s, numa máquina em que a CPU já era o recurso disputado.

**Próximos passos:** *session timeout* menor no broker (failover), snapshots do livro, group commit na aplicação, disco rápido ou PostgreSQL gerenciado, 3 brokers Kafka, OIDC (Keycloak) com RS256, segredos num cofre e assinatura das imagens com Cosign.

# 10. Divisão de responsabilidades

| Integrante | Frente | Na Entrega 3 |
| --- | --- | --- |
| Georgiana Maria | Arquitetura, particionamento e failover | Cliente Kafka, matching-engine (replay e failover), correção da durabilidade do Kafka, teste de queda do motor, ADR-001/004, C4, trade-offs, este documento e o README |
| Túlio Neiva | Ordens, carteiras e gateway | JWT, migrations da Entrega 3, reserva, outbox, liquidação em lote e DLQ, API de ordens, testes de integração do PostgreSQL, ADR-003/006 |
| Micael Targino | Cotações, observabilidade e CI | Plataforma HTTP e métricas, Quote Service, teste de carga, dashboards, Makefile e smoke test, CI e segurança das imagens, ADR-002/008, plano e resultados dos testes |
| Vitor Reis | Motor de negociação e testes | Go 1.26 e dependências, núcleo determinístico do motor, naive-service, verificador de invariantes, teste e2e, experimento, testes de partição, Compose da aplicação, diagramas de sequência, ADR-005/007 |

# 11. Uso de IA

Ver a seção "Ferramentas de IA utilizadas" do [README](../README.md), que é a declaração oficial do grupo.
