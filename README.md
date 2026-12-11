# Plataforma de Negociação de Ativos

Projeto Final de Engenharia de Sistemas Distribuídos (2026.2).

Uma plataforma de negociação de ativos, no estilo das exchanges de criptomoedas, em que **cada negociação atualiza o preço do ativo**. O preço precisa continuar correto quando ordens do mesmo ativo chegam ao mesmo tempo em servidores diferentes. O projeto explora na prática o dilema **consistência x disponibilidade** do teorema CAP.

> Status: **Projeto 03, entrega final** (11/12/2026). Documento da entrega: [docs/ENTREGA-03.md](docs/ENTREGA-03.md).

## Problema

Quando vários servidores processam ordens do mesmo ativo ao mesmo tempo, aparecem três problemas:

- **Atualização perdida:** duas negociações paralelas leem o mesmo preço e uma sobrescreve a outra. No nosso experimento, 93% das atualizações se perderam.
- **Preços divergentes:** clientes ligados a servidores diferentes veem valores diferentes.
- **Saldo gasto duas vezes:** ordens simultâneas usam o mesmo saldo.

## Decisão central: consistência x disponibilidade

| Caminho | Escolha | Como | Custo aceito (medido) |
| --- | --- | --- | --- |
| Execução de ordens e preço | Consistência (CP) | Cada ativo tem um único dono: partição do Kafka + *consumer group* ([ADR-001](docs/adr/0001-dono-unico-por-ativo.md)) | 14 a 17 s sem execução para os ativos da partição cujo motor caiu |
| Saldo das carteiras | Consistência (ACID) | Reserva atômica no PostgreSQL + *Transactional Outbox* ([ADR-003](docs/adr/0003-reserva-acid-e-outbox.md)) | Ordem recusada (503) com o banco fora; ~200 ordens/s limitadas pelo `fsync` |
| Consulta de cotações | Disponibilidade (AP) | Visão materializada no Redis + cache local ([ADR-002](docs/adr/0002-cotacoes-eventualmente-consistentes.md)) | Cotação chega com p95 de 365–450 ms; marcada como `stale` se o Redis cair |

Se o motor dono de um ativo cair, **só os ativos daquela partição** ficam sem execução até o Kafka redistribuí-la. A nova dona reconstrói o livro relendo o log ([ADR-004](docs/adr/0004-replay-deterministico.md)).

## Arquitetura

![C4 nível 2](docs/architecture/c4-containers.svg)

| Serviço | Réplicas | Papel |
| --- | --- | --- |
| `order-service` | 2 | Recebe ordens, reserva saldo, outbox e relay para o Kafka, liquidação em lote com DLQ, emissor de JWT de demonstração |
| `matching-engine` | 3 | Casa as ordens das partições que possui; replay determinístico ao receber uma partição |
| `quote-service` | 2 | Projeta as negociações no Redis; REST e WebSocket; cache local se o Redis cair |
| `naive-service` | 3 | Grupo de controle do experimento: preço atualizado sem coordenação |

Também sobem Kong (gateway), Kafka, PostgreSQL, Redis, Prometheus, Grafana e Jaeger: 18 containers ao todo.

- [Documento da Entrega 3](docs/ENTREGA-03.md): itens da entrega, arquitetura, padrões, roteiro da apresentação, lições aprendidas.
- [ADRs](docs/adr/): 8 decisões arquiteturais, com os resultados medidos.
- [Trade-offs](docs/TRADE-OFFS.md) e [plano e resultados dos testes](docs/TESTES.md).
- [Diagramas](docs/architecture/): C4 níveis 1 e 2, sequência do fluxo de ordem e do failover.

## Stack

| Camada | Tecnologia |
| --- | --- |
| Serviços | Go 1.26 (franz-go, pgx, go-redis) |
| API Gateway | Kong 3.8 (DB-less): JWT, rate limit, `X-Request-ID` |
| Eventos e particionamento | Apache Kafka 3.8 (KRaft), 6 partições, chave = ativo |
| Dados | PostgreSQL 16 (carteiras) e Redis 7.4 (cotações) |
| Tempo real | WebSocket |
| Observabilidade | Prometheus, Grafana (dashboard provisionado) e Jaeger |
| Testes | go test (unitário, fuzz, integração, e2e), k6 (carga), `docker network disconnect` e `docker kill` (falhas) |
| Infra e segurança | Docker Compose, GitHub Actions, govulncheck, Trivy, SBOM CycloneDX, imagens distroless não-root |

As justificativas estão no [ADR-005](docs/adr/0005-stack-go-kafka-kong.md).

## Como executar

Pré-requisitos: Docker com Compose v2.20 ou superior, `make` e Go 1.26 (este só para os testes fora dos containers). Reserve uns 6 GB de memória para o Docker.

```bash
cp .env.example .env   # troque JWT_SECRET e as senhas fora do ambiente local
make up-app            # sobe os 18 containers e espera todos ficarem saudáveis (alguns minutos na primeira vez)
make smoke             # fluxo completo pelo gateway: token, ordem, negociação, liquidação, cotação
```

Se as portas 5432 ou 6379 já estiverem em uso na sua máquina, mude `POSTGRES_PORT` e `REDIS_PORT` no `.env`.

### Usando a API

Usuários de demonstração: `alice`, `bob`, `carol`, `dave` e `trader0001` a `trader2000`. Senha: `DEMO_PASSWORD` (padrão `demo`).

```bash
TOKEN=$(curl -s localhost:8000/api/auth/token -d '{"user_id":"alice","password":"demo"}' | jq -r .access_token)

curl -s localhost:8000/api/orders -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: pedido-1" \
  -d '{"symbol":"BTC","side":"SELL","price":35000000,"qty":1}'           # 202 Accepted; repetir a chave devolve 200

curl -s localhost:8000/api/wallet  -H "Authorization: Bearer $TOKEN"
curl -s localhost:8000/api/quotes/BTC                                    # cotações são públicas
websocat "ws://localhost:8000/ws?symbols=BTC,ETH"                        # cotações em tempo real
```

Preços e saldos são inteiros em centavos.

| Endereço | O quê |
| --- | --- |
| http://localhost:8000 | API Gateway (Kong) |
| http://localhost:3000 | Grafana, dashboard "Exchange" (acesso anônimo, somente leitura) |
| http://localhost:9090 | Prometheus |
| http://localhost:16686 | Jaeger |

### Testes

| Comando | O que faz | Precisa do ambiente? |
| --- | --- | --- |
| `make test` | Unitários com `-race` (livro de ofertas, motor, JWT, cotações) | Não |
| `make fuzz` | Fuzz do livro de ofertas por 60 s | Não |
| `make test-integration` | Reserva, idempotência, liquidação e DLQ no PostgreSQL; script Lua no Redis | Sim (`make up`) |
| `make test-e2e` | 600 ordens concorrentes pelo gateway e conferência dos invariantes | Sim (`make up-app`) |
| `make verify` | Confere log x liquidação x cotação x carteiras | Sim |
| `make experiment` | Atualização perdida: `naive` x `atomic` | Sim |
| `make load RATE=200 DURATION=60s` | Teste de carga com k6 e métricas internas do Prometheus | Sim |
| `make chaos-engine` | Mata uma instância do motor com carga e mede o failover | Sim |
| `make chaos-partition` | Isola Redis, Kafka e PostgreSQL da rede, um por vez | Sim |
| `make up-bench` | Sobe o ambiente com o PostgreSQL em memória, para medir a arquitetura sem o disco | — |

Para desligar: `make down` (apaga também os volumes; na próxima subida o banco volta ao estado inicial).

## Resultados

Medidos em 10/12/2026, num notebook com Docker Desktop (WSL2). Detalhes e saídas brutas em [docs/TESTES.md](docs/TESTES.md) e [docs/resultados/](docs/resultados/).

| Critério | Meta | Resultado |
| --- | --- | --- |
| Zero atualizações perdidas | Preço final = recalculado do log | **Atingido**: `make verify` depois de cada teste |
| Comparação com versão ingênua | Ingênua perde; proposta, zero | **Atingido**: ingênua perdeu 2.802 de 3.000 (93%); proposta, 0 |
| Saldo nunca negativo | 0 carteiras negativas | **Atingido**: 200 ordens simultâneas sobre R$ 500 aceitam exatamente 50 |
| Atraso da cotação | p95 < 500 ms | **Atingido** abaixo da saturação: 365–450 ms |
| Custo da consistência | Ativo volta em < 15 s; demais não param | **Parcial**: 14,0 s e 17,1 s em duas rodadas; os demais não param |
| Partição de rede | Cotações disponíveis; ordens 503, nunca divergentes | **Atingido** para Redis, Kafka e PostgreSQL |
| Vazão | 2.000 ordens/s | **Não atingido**: ~200/s com disco real, limitado pelo `fsync` do banco (17 ms nesta máquina) |
| Latência de execução | p95 < 100 ms | **Não atingido** nesta máquina: aceite com p95 de 575–864 ms a 100–200 ordens/s |

## CI/CD e segurança

- **`ci`**: formatação, `go vet`, testes com `-race`, fuzz, testes de integração com PostgreSQL e Redis reais. Depois sobe o ambiente completo e roda smoke, e2e, uma carga curta (200 ordens/s por 30 s) e o verificador de invariantes.
- **`security`**: `govulncheck`, Trivy no repositório e em cada imagem (falha em HIGH/CRITICAL com correção disponível) e SBOM CycloneDX por serviço ([ADR-008](docs/adr/0008-supply-chain-e-pipeline.md)).
- **Zero Trust:** o Kong valida o JWT e cada serviço valida de novo. Imagens distroless, usuário não-root, sem shell.

## Estrutura

```
cmd/                 order-service, matching-engine, quote-service, naive-service e verify
internal/orders      reserva, outbox, relay, liquidação, API de ordens
internal/engine      motor determinístico por partição (replay, IDs, seq)
internal/orderbook   livro de ofertas (prioridade preço-tempo)
internal/quotes      visão no Redis (Lua), cache local, WebSocket
internal/naive       grupo de controle do experimento
internal/platform    HTTP, métricas, healthcheck, desligamento gracioso
internal/auth        JWT
internal/kafkax      produtor e consumidor do Kafka
test/e2e             teste ponta a ponta pelo gateway
loadtest/            cenários do k6
scripts/             smoke, carga, experimento, caos, verificação
migrations/          esquema e dados de demonstração e de carga
compose/, deploy/    Compose por camada; Kong, Prometheus, Grafana
docs/                documento da entrega, ADRs, trade-offs, testes, diagramas
```

## Equipe

| Integrante | GitHub | Responsabilidade |
| --- | --- | --- |
| Georgiana Maria | @georgianagraca | Arquitetura, particionamento e failover |
| Túlio Neiva | @tuliorneiva | Ordens, carteiras e gateway |
| Micael Targino | @MicaelTargino | Cotações, observabilidade e CI |
| Vitor Reis | @Vitoreism | Motor de negociação e testes |

## Ferramentas de IA utilizadas

### Ferramentas

O grupo usou duas ferramentas da Anthropic como apoio. As decisões do projeto foram todas do grupo: o tema, a arquitetura, as tecnologias, o que testar e como interpretar os resultados. A IA ajudou a executá-las.

- **Claude, no chat:** apoio na redação e na organização dos documentos das Entregas 1 e 2.
- **Claude Code (modelo Claude Opus):** assistente no repositório durante a Entrega 3. Escreveu partes do código e dos testes seguindo as decisões do grupo registradas nos ADRs, executou os testes, preparou rascunhos da documentação e ajudou no envio dos arquivos ao GitHub.

### Onde cada ferramenta atuou

| Parte do trabalho | O que ficou com o grupo | Apoio da IA |
| --- | --- | --- |
| Tema e proposta (Entrega 1) | Escolha do tema, do escopo e do problema a resolver | Claude (chat): levantamento de opções e rascunho do texto (análise, redação) |
| Arquitetura (Entrega 2): C4, ADRs 001–005, stack, padrões | As decisões de arquitetura registradas nos ADRs e o plano de validação de cada uma | Claude (chat): rascunho do documento e dos diagramas (documentação) |
| Ambiente e esqueleto de código (Entrega 2) | Serviços, stack e infraestrutura definidos no ADR-005 | Claude (chat): arquivos do Compose, do CI e do esqueleto de código (geração de código) |
| Serviços e verificador de invariantes (Entrega 3) | Decisões de comportamento e de design, registradas nos ADRs; cada arquivo lido e enviado pela pessoa responsável pela frente | Claude Code: escrita de partes da implementação, seguindo essas decisões (geração de código) |
| Testes de integração, e2e, carga e caos | O que validar e as metas, definidos nos ADRs da Entrega 2; interpretação dos resultados | Claude Code: escrita de partes dos testes, execução e coleta dos números (testes, análise) |
| Documentação da Entrega 3: ADRs, trade-offs, testes, documento da entrega e README | Revisão e aprovação dos textos | Claude Code: rascunhos (documentação, redação) |
| Envio ao repositório | Divisão dos commits por frente, leitura de cada arquivo, aprovação por outro integrante e decisão de cada merge | Claude Code: rascunho do plano de commits por autor, comparação de cada arquivo com a versão da `main`, resumo das mudanças, branches e pull requests e, quando o integrante pedia, o merge dos PRs dele depois de aprovados (revisão, automação do git) |

### Como a IA foi orientada

A IA trabalhou com material produzido pelo grupo:

- **Contexto fornecido:** o documento de definição do tema do projeto e seus detalhamentos.
- **As decisões eram do grupo:** a IA implementava o que o grupo tinha decidido nos ADRs, sem redecidir. Mudanças de rumo, como trocar o Toxiproxy por `docker network disconnect`, também foram decisões do grupo.
- **Só números medidos:** os resultados publicados são saídas de testes executados no ambiente, guardadas em `docs/resultados/`.

### Avaliação

**O que funcionou.** A IA acelerou a implementação: com as decisões do grupo já registradas nos ADRs, ela ajudou a transformá-las em código e testes em pouco tempo, o que deixou mais tempo para testar o sistema sob carga e sob falhas. O mais útil foi rodar o sistema de verdade e medir. Os testes de carga e de falha encontraram seis defeitos (TESTES.md, seção 7). Um deles vinha da Entrega 2: o log do Kafka estava fora do volume persistente. No envio, comparar cada arquivo com a versão da `main` antes do commit deu um resumo do que mudava em cada um e encontrou inconsistências entre documentos, como uma referência de seção errada no `docs/ENTREGA-03.md`. Rodar os exemplos de uso deste README contra o ambiente no ar mostrou que alguns estavam errados (o nome do campo da quantidade, o campo do token na resposta do login e autenticação pedida em rotas públicas); foram corrigidos antes da entrega.

**O que precisou ser corrigido.** Algumas versões iniciais de trechos gerados pela IA estavam erradas, e foram os testes que mostraram:
- a liquidação de uma negociação por transação não aguentava a carga;
- um teste de integração, rodando contra o ambiente no ar, criou uma negociação impossível que travou o consumidor, e por isso surgiu a DLQ;
- o primeiro teste de queda do motor media o tempo errado, porque o Docker reiniciava o container sozinho;
- um script de partição ficou preso esperando um preço que a carga de fundo alterava;
- o script de carga do k6 tinha o segredo do JWT escrito no código; passou a lê-lo do `.env`.

Também foi preciso cortar afirmações sem medição: o texto de um ADR dizia quanto tempo o replay levava antes de esse tempo ter sido medido. O motor passou a registrar a duração do replay, e o valor medido (0,11–0,20 s para 252 ordens) substituiu a estimativa. Da mesma forma, a recuperação do motor chegou a constar como atingida depois de uma única rodada (14,0 s); a segunda rodada deu 17,1 s, e o resultado passou a ser **parcial**.

**O que foi descartado ou ficou de fora.** O Toxiproxy, previsto na Entrega 2, foi trocado por `docker network disconnect`, que reproduz a partição sem mais um componente. A meta de 2.000 ordens/s não foi atingida. Preferimos publicar o número real (~200/s) e a causa medida a desligar a durabilidade do banco para bater a meta. A varredura com o banco em memória, que tiraria o disco da conta, ficou inconclusiva: a máquina saturou de CPU e memória durante o teste, e os números ficaram registrados como inconclusivos (TESTES.md, seção 4.2), não como resultado.
