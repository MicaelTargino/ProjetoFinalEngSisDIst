# Trade-offs

Cada decisão do projeto ganhou alguma coisa e pagou por ela. Esta página junta os trade-offs dos ADRs e os que apareceram só na implementação e nos testes. Os números citados estão em [TESTES.md](TESTES.md).

## 1. Consistência x disponibilidade (CAP), por caminho

| Caminho | Escolha | O que ganhamos | O que pagamos | Medido em |
| --- | --- | --- | --- | --- |
| Execução de ordens e preço | **CP**: dono único por ativo (ADR-001) | Zero atualização perdida, por construção, sem lock no caminho crítico | Ativos da partição do motor que cai ficam alguns segundos sem execução | `make chaos-engine` |
| Saldo | **CP**: reserva ACID no PostgreSQL (ADR-003) | Impossível gastar o mesmo saldo duas vezes | Sem banco, a ordem é recusada (503) | `make chaos-partition`, `TestConcurrentReservationsNeverOverspend` |
| Cotação | **AP**: visão materializada no Redis e cache local (ADR-002) | Cotação no ar com o Redis, o Kafka ou o motor fora | Pode chegar alguns ms atrasada, ou desatualizada (marcada com `X-Quote-Stale`) durante uma partição | `make chaos-partition`, `quote_propagation_seconds` |

**Por que não um lado só:** CP em tudo derrubaria as telas dos traders a cada falha do motor; AP em tudo exigiria desfazer negociações já confirmadas. A divisão segue o custo do erro: dinheiro errado é inaceitável, cotação atrasada alguns milissegundos é tolerável.

## 2. Dono único por ativo (ADR-001)

| Ganho | Custo |
| --- | --- |
| Livro de ofertas sem locks, determinístico | Um ativo "quente" não escala além de uma goroutine |
| Paralelismo entre ativos (6 partições, 3 instâncias) | O número de partições fixa o teto de paralelismo e é difícil de mudar depois (muda o mapeamento ativo → partição) |
| Failover automático pelo consumer group | Detectar uma instância morta sem aviso (`kill -9`) leva o *session timeout* do grupo (6 s); somado ao rebalance, o failover levou 14 e 17 s nos testes, em torno da meta de 15 s |

## 3. Replay determinístico em vez de snapshot (ADR-004)

| Ganho | Custo |
| --- | --- |
| Nenhum banco no caminho crítico do motor; auditoria completa (o preço pode ser recalculado do log) | O tempo de replay cresce com o log: nos testes, dezenas de milhares de ordens são relidas em menos de 1 s, mas em produção seriam necessários snapshots periódicos |
| Republicação depois de uma queda gera **as mesmas** negociações (mesmos IDs e seq) | Qualquer não-determinismo no motor (relógio local, ordem de mapa, aleatório) quebraria a garantia; o motor usa o timestamp do registro no Kafka, nunca o relógio |
| Retenção infinita do tópico `orders` | Disco cresce sem limite. **Defeito encontrado:** o volume do Kafka estava montado no diretório errado e o log sumia ao recriar o container (corrigido nesta entrega) |

## 4. Transactional Outbox com polling (ADR-003)

| Ganho | Custo |
| --- | --- |
| Ordem aceita nunca se perde: com o Kafka fora, ela espera no outbox | Até 20 ms de latência extra (polling) e consultas constantes ao banco |
| Sem 2PC entre banco e Kafka | Entrega *at-least-once*: o motor descarta ordens repetidas pelo ID, e o conjunto de IDs vistos cresce com o log |
| Load shedding simples: acima de `MAX_OUTBOX_BACKLOG`, 503 | Duas réplicas do relay pegam lotes diferentes (`SKIP LOCKED`); duas ordens do mesmo ativo podem entrar no log fora da ordem de aceite. A ordem do log é a que vale para a execução |
| | CDC com Debezium seria mais eficiente, mas adiciona o Kafka Connect ao ambiente |

## 5. Liquidação em lote (ADR-006)

| Ganho | Custo |
| --- | --- |
| Um `fsync` por lote: o atraso da liquidação, que chegava a milhares de negociações, zera logo após a carga | Um lote segura locks de várias carteiras por mais tempo |
| Atualizações em ordem fixa: sem deadlock entre réplicas | Lote com erro permanente é refeito uma a uma (lento, mas raro) |
| DLQ: uma negociação impossível não trava a partição | Alguém precisa olhar a DLQ (métrica `settlement_trades_total{result="dead_letter"}`) |

## 6. Durabilidade x vazão no banco

Toda ordem aceita é um `COMMIT` que espera o `fsync` do WAL. Na máquina de testes, cada `fsync` leva cerca de 17 ms (~60 por segundo). Isso limita a vazão muito antes da arquitetura.

| Configuração | Vazão máxima medida | Risco |
| --- | --- | --- |
| `synchronous_commit=on` (padrão, usado no ambiente) | **~200 ordens/s** (188/s aceitas a 200/s pedidas; satura em 210/s) | Nenhum: ordem confirmada ao cliente está no disco |
| `synchronous_commit=off` e dados em memória (`make up-bench`) | Inconclusivo: com o host saturado, o gargalo passou para a CPU (TESTES.md, 4.2) | Uma queda do PostgreSQL perderia as últimas ordens já confirmadas com 202. **Só para medir a arquitetura sem o disco** |

A conclusão para produção é usar disco com `fsync` rápido (NVMe/SSD de servidor), e não desligar a durabilidade.

## 7. Segurança

| Decisão | Ganho | Custo / dívida |
| --- | --- | --- |
| JWT validado no Kong **e** no `order-service` (Zero Trust) | Um serviço alcançado por dentro da rede não aceita token falso | Duas validações por requisição (barato com HS256) |
| HS256 com segredo compartilhado | Simples, sem infraestrutura extra | Todos que validam podem emitir. Com um provedor OIDC seria RS256 (só o emissor tem a chave privada) |
| Emissor de demonstração em vez de OIDC | Fluxo de ordens fechado e testado dentro do prazo | **Dívida:** previsto na Entrega 2, não entregue. O sistema só depende do JWT, então trocar o emissor não muda os serviços |
| Segredos no `.env` (fora do Git) | Simples para desenvolvimento | **Dívida:** sem cofre (Vault, SOPS). O segredo de desenvolvimento do `kong.yml` está documentado e excluído do scan |
| Imagens distroless, não-root, varridas e com SBOM (ADR-008) | Superfície mínima, inventário do que foi entregue | Sem assinatura (Cosign), porque as imagens não são publicadas num registry |

## 8. Infraestrutura de testes

| Decisão | Ganho | Custo |
| --- | --- | --- |
| 1 broker Kafka | Ambiente cabe num notebook (18 containers) | Ponto único de falha; o teste de queda do broker mostra o load shedding, não a tolerância do Kafka |
| `docker network disconnect` em vez de Toxiproxy (ADR-007) | Partição real, sem mudar a configuração dos serviços | Não simula rede lenta nem perda parcial de pacotes |
| Healthcheck do Kafka a cada 30 s (era 5 s) | A checagem abre uma JVM; a cada 5 s ela sozinha consumia mais de 1 CPU com o sistema parado | Uma falha do broker demora até 30 s para aparecer como *unhealthy* no Compose |
