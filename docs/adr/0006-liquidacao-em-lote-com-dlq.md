# ADR-006: Liquidação em lote, idempotente, com Dead Letter Queue

- **Status:** aceito
- **Data:** 10/12/2026

## Contexto

O `order-service` consome o tópico `trades` e aplica cada negociação às carteiras e às ordens (ADR-003). A primeira implementação liquidava **uma negociação por transação**, em sequência. No teste de carga isso virou o gargalo: cada `COMMIT` espera o `fsync` do WAL do PostgreSQL (17 ms no disco da máquina de testes), e o consumidor acumulou mais de 7.000 negociações de atraso a 200 ordens/s. As ordens já estavam executadas, mas o saldo e o status só apareciam minutos depois.

O mesmo teste revelou um segundo problema: uma negociação **impossível de liquidar** (no caso, criada por um teste que montou uma ordem sem reserva) fazia o consumidor tentar de novo para sempre. Como o offset só avança depois da liquidação, a partição inteira parava.

## Decisão

1. **Lote por poll.** Cada leitura do Kafka (até 1.000 negociações) é liquidada numa única transação:
   - `INSERT ... SELECT FROM unnest(...) ON CONFLICT DO NOTHING RETURNING trade_id` registra o lote em `settled_trades` e devolve só as negociações novas (idempotência mantida, inclusive para cópias repetidas dentro do mesmo lote);
   - os efeitos de todas as negociações novas são **somados** por carteira e por ordem;
   - as linhas são atualizadas numa ordem fixa (usuário, ativo). Como as somas comutam, o resultado é igual ao da aplicação uma a uma, e duas réplicas travam as linhas sempre na mesma ordem, o que elimina deadlocks.
2. **Retry e DLQ.** Erro transitório (banco fora, timeout): o lote é tentado de novo com espera crescente, sem confirmar o offset. Erro permanente (violação de restrição, SQLSTATE classe 23, ou ordem inexistente): o lote é refeito uma negociação por vez, e a que falha vai para a tabela `settlement_dlq`, com o payload e o erro. As outras seguem.

## Alternativas consideradas

| Alternativa | Por que foi descartada |
| --- | --- |
| Manter uma transação por negociação e aumentar o paralelismo (mais partições/réplicas) | Multiplica as conexões e os `fsync`; não resolve o custo por negociação. |
| `synchronous_commit = off` no banco | Resolve a vazão, mas uma queda do PostgreSQL pode perder liquidações já confirmadas ao Kafka. Usado só no benchmark para isolar o disco (docs/TESTES.md). |
| Descartar a negociação problemática (só logar) | Perde a evidência. A DLQ guarda tudo para análise e reprocessamento manual. |
| DLQ como tópico do Kafka | Funcionaria; uma tabela no mesmo banco é mais simples de consultar e faz parte da mesma transação de diagnóstico. |

## Consequências

**Positivas**

- Um `fsync` por lote, e não por negociação: depois da mudança, o atraso da liquidação zerou logo após cada teste de carga (docs/TESTES.md).
- Uma negociação venenosa não trava mais a partição (`TestPoisonTradeGoesToDeadLetter`).

**Negativas**

- Um lote grande segura locks de várias carteiras por mais tempo, o que pode atrasar reservas de ordens novas desses usuários.
- Quando o lote tem um erro permanente, a reaplicação uma a uma é lenta. Isso é aceitável porque o caso é raro.
- A DLQ precisa de alguém olhando: a métrica `settlement_trades_total{result="dead_letter"}` existe para virar alerta.

## Validação

`TestSettleBatchCountsEachTradeOnce`, `TestSettlementIsCorrectAndIdempotent`, `TestPoisonTradeGoesToDeadLetter` (PostgreSQL real) e o verificador `make verify`: cada negociação do log liquidada exatamente uma vez e saldo bloqueado igual às reservas abertas.
