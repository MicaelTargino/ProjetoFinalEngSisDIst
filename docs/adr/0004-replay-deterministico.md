# ADR-004: Estado do motor reconstruído por replay determinístico (Event Sourcing)

- **Status:** aceito e validado (Entrega 3)
- **Data:** 06/11/2026

## Contexto

O livro de ofertas vive na memória do motor. Quando uma instância cai e outra assume a partição (ADR-001), a nova dona precisa do livro exatamente como estava. Persistir o livro a cada ordem num banco recolocaria um sistema externo no caminho crítico.

## Decisão

- O tópico `orders` é o **log de eventos** e a fonte da verdade do motor. Ele tem retenção infinita (`retention.ms=-1`).
- O motor é **determinístico**: o resultado depende só da sequência de ordens. O ID de cada negociação é `p<partição>-o<offset>-<n>`, e o `seq` é um contador por ativo.
- Ao receber uma partição, a instância obtém o offset confirmado pelo dono anterior e relê a partição desde o início:
  - antes desse offset: **replay silencioso**, que reconstrói o livro sem publicar nada;
  - a partir dele: processamento normal.
- O offset só é confirmado **depois** que as negociações foram publicadas. Se o processo cair entre publicar e confirmar, a nova dona reprocessa a ordem e publica negociações **com os mesmos IDs**. Os consumidores descartam essas duplicatas (`settled_trades` e o `seq` no Redis).

O resultado é um efeito *exactly-once* com um mecanismo *at-least-once*: determinismo mais consumidores idempotentes.

## Alternativas consideradas

| Alternativa | Por que foi descartada |
| --- | --- |
| Persistir o livro no PostgreSQL ou Redis a cada ordem | Latência e um ponto de contenção no caminho crítico. |
| Transações do Kafka (*exactly-once semantics*) | Viável, mas aumenta o acoplamento com a configuração do broker. Idempotência nos consumidores é mais simples de testar. |
| Snapshots periódicos | Necessários a longo prazo (ver consequências), mas não para o volume desta entrega. |

## Consequências

**Positivas**

- Failover sem perda e sem divergência, demonstrável por teste unitário.
- Auditoria completa: qualquer preço pode ser recalculado a partir do log.

**Negativas**

- O tempo de replay cresce com o tamanho do log. Na Entrega 3 avaliaremos snapshots do livro por partição (offset + estado) para limitar esse tempo.
- O conjunto de IDs de ordens já vistas (deduplicação) também cresce com o log; os snapshots resolvem os dois problemas.
- Qualquer não-determinismo no motor (relógio, mapa iterado sem ordem, número aleatório) quebraria a garantia. O código evita isso e o teste de replay protege contra regressões.

## Como será validado

`TestReplayProducesIdenticalTrades`, `TestFailoverContinuesWhereOldOwnerStopped`, `TestSeqHasNoGapsPerSymbol` e `TestDuplicateOrderIsIgnored`. Na Entrega 3, `make chaos-engine` mede o tempo de failover com carga.

## Resultados (Entrega 3)

| Validação | Resultado |
| --- | --- |
| `TestReplayProducesIdenticalTrades`, `TestSeqHasNoGapsPerSymbol`, `TestDuplicateOrderIsIgnored` | Passam (2.000 a 3.000 ordens aleatórias, com duplicatas) |
| `TestFailoverContinuesWhereOldOwnerStopped` | A união do que o dono antigo e a dona nova publicaram é igual ao que um único motor publicaria |
| `TestRepublishAfterCrashUsesSameIDs` | Publicou até 300, confirmou até 250: a dona nova republica 250–299 com os **mesmos IDs e seq**, que os consumidores descartam |
| `make chaos-engine` | Depois do `SIGKILL` com carga, `make verify` confirma: seq de 1 a N sem lacunas em todos os ativos e cada negociação liquidada uma vez |

**Implementação:** o franz-go chama `AdjustFetchOffsetsFn` com os offsets confirmados das partições recebidas. O motor guarda esse valor como limite do replay e manda o consumo começar do início do log. Só confirma offsets que já passaram desse limite, para o offset do grupo nunca andar para trás durante um replay.

**Defeito encontrado nos testes:** o volume do Kafka estava montado em `/var/lib/kafka/data`, mas a imagem gravava em `/tmp/kafka-logs`. O log de ordens (a fonte da verdade deste ADR) sumia ao recriar o container. Corrigido com `KAFKA_LOG_DIRS` em `compose/infra.yml`.

**Tempo de replay:** o motor registra quanto cada replay levou. No teste de queda, as 252 ordens de uma partição foram relidas em 0,11–0,20 s, uma fração pequena dos 14–17 s do failover (dominado pelo *session timeout* e pelo rebalance). O tempo cresce com o log, por isso **snapshots** continuam como próximo passo.
