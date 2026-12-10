# ADR-007: Validação por invariantes e por falhas reais de rede

- **Status:** aceito
- **Data:** 10/12/2026

## Contexto

Os ADRs 001 a 004 fazem promessas que testes unitários não conseguem provar sozinhos: "nenhuma atualização perdida", "failover sem divergência", "cotação disponível com o Redis fora", "ordem recusada sem banco". Essas promessas só valem com Kafka, PostgreSQL e Redis reais, várias réplicas e falhas acontecendo durante a carga.

A Entrega 2 previa o Toxiproxy para simular falhas de rede.

## Decisão

1. **Verificador de invariantes (`cmd/verify`, `make verify`).** Depois de qualquer teste, ele lê o tópico `trades` inteiro e confere contra o banco e o Redis:
   - seq de cada ativo de 1 a N, sem lacunas;
   - cópias republicadas (failover) com conteúdo idêntico ao original;
   - cada negociação do log liquidada exatamente uma vez;
   - cotação no Redis igual à última negociação do log;
   - nenhum saldo negativo, soma de cada ativo igual à oferta inicial (`asset_supply`), e saldo bloqueado igual ao que as ordens abertas reservaram;
   - outbox vazio.
2. **Falhas reais em vez de simuladas:**
   - `make chaos-engine` mata uma instância do motor com `SIGKILL` durante a carga e mede o tempo até as 6 partições terem dono de novo;
   - `make chaos-partition` usa `docker network disconnect` para isolar o Redis, o Kafka e o PostgreSQL. Os processos continuam vivos, mas sem rede, como numa partição de verdade.

   Os dois terminam chamando o verificador.
3. **Experimento de controle (`make experiment`).** O `naive-service` (ler, calcular, gravar sem coordenação) recebe o mesmo volume de negociações concorrentes, para mostrar o problema que a arquitetura resolve.

## Alternativas consideradas

| Alternativa | Por que foi descartada |
| --- | --- |
| Toxiproxy entre cada serviço e cada dependência | Exige reescrever os endereços de todos os serviços para passar pelo proxy. Para os cenários do projeto (dependência inalcançável), desconectar da rede é mais fiel e não muda a configuração. Latência e perda parcial de pacotes ficaram de fora. |
| Conferir só pela API (saldos e cotações) | Não detecta liquidação duplicada nem lacuna de seq; o log é a fonte da verdade e precisa ser lido. |
| Jepsen ou similar | Fora do escopo e do tempo do projeto. |

## Consequências

**Positivas**

- Cada critério de sucesso do README tem um comando que o mede, e os resultados estão em `docs/resultados/`.
- O verificador já encontrou dois defeitos reais (docs/TESTES.md, seção "Defeitos encontrados").

**Negativas**

- Os testes de caos dependem do Docker local e levam alguns minutos. No CI roda só a parte rápida (smoke, e2e, carga curta e verificador).
- `docker network disconnect` simula partição total, não rede lenta ou intermitente.
