# ADR-005: Stack tecnológico (Go, Kafka, PostgreSQL, Redis, Kong)

- **Status:** aceito (revisado em 10/12/2026)
- **Data:** 06/11/2026

## Contexto

A proposta da Entrega 1 deixou em aberto Go ou Java e Kong ou Traefik. A escolha precisa favorecer baixa latência, binários pequenos para containers, facilidade de testar concorrência e o tempo de aprendizado de uma equipe de 5 pessoas.

## Decisão

Adotar o stack da seção 3: Go 1.24, Apache Kafka 3.8 (KRaft) com o cliente franz-go, PostgreSQL 16, Redis 7, Kong 3.8 (DB-less), Prometheus, Grafana e Jaeger, testes com go test, k6 e Toxiproxy, e entrega com Docker Compose e GitHub Actions. A justificativa de cada escolha está na tabela daquela seção.

## Consequências


- Parte da equipe precisa aprender Go. Mitigação: pares misturando quem conhece com quem está aprendendo, e o esqueleto inicial do repositório serve de base.
- Um único broker Kafka no Compose é um ponto único de falha. É aceitável para desenvolvimento; na Entrega 3 avaliaremos 3 brokers com `min.insync.replicas=2` para o teste de resiliência.
- **Limitação de segurança assumida:** na primeira versão, o endpoint `/api/auth/token` emitirá tokens para usuários de demonstração sem senha. O segredo JWT de desenvolvimento está no `.env.example` e no `kong.yml`. Na Entrega 3: provedor OIDC (ex.: Keycloak) e segredo vindo de um cofre.

## Revisão da Entrega 3 (10/12/2026)

| Item | Previsto | Como ficou | Motivo |
| --- | --- | --- | --- |
| Linguagem | Go 1.24 | **Go 1.26** | A 1.24 saiu do suporte em fevereiro de 2026 e não recebe correções de segurança da biblioteca padrão (ADR-008). |
| Injeção de falhas | Toxiproxy | **`docker network disconnect`** e `docker kill` | Partição real sem reescrever os endereços dos serviços (ADR-007). |
| Kafka | Avaliar 3 brokers | **1 broker** | O teste de resiliência focou no motor (dono único) e nas dependências isoladas. Com 3 brokers, o ambiente passaria de 18 para 20 containers numa máquina que já é o gargalo dos testes de carga. Documentado em docs/TRADE-OFFS.md. |
| Autenticação | Provedor OIDC (Keycloak) | **Emissor JWT de demonstração** (usuário + `DEMO_PASSWORD`), validado no Kong e de novo no `order-service` | Prioridade para fechar o fluxo de ordens com testes. O resto do sistema só depende do JWT, então trocar o emissor por um OIDC não muda os serviços. |
| Segredo JWT | Cofre de segredos | **`.env`** (fora do Git) e `kong.yml` de desenvolvimento | Mesmo motivo; registrado como dívida em docs/TRADE-OFFS.md. |
| Cliente Kafka | franz-go | franz-go | `AdjustFetchOffsetsFn` permitiu implementar o replay do ADR-004 exatamente como descrito. |
