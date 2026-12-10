// verify confere os invariantes do sistema depois de um teste (make verify).
// Rode com o sistema parado de receber ordens, para a liquidação alcançar o log.
//
//  1. Log de negociações (Kafka): seq de cada ativo sem lacunas; quantas
//     negociações foram republicadas (failover) com o mesmo ID.
//  2. Liquidação (PostgreSQL): cada negociação do log aplicada exatamente uma vez.
//  3. Cotação (Redis): preço e seq iguais aos da última negociação do log.
//  4. Carteiras: nenhum saldo negativo; soma de cada ativo igual à oferta
//     inicial (nada criado nem destruído); saldo bloqueado igual ao que as
//     ordens abertas reservaram.
//
// Os usuários "test-*" são criados pelos testes de integração, que montam
// situações impossíveis de propósito (ex.: a negociação venenosa da DLQ), e
// ficam fora das verificações de saldo.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/equipe-sd/exchange/internal/domain"
	"github.com/equipe-sd/exchange/internal/platform"
	"github.com/equipe-sd/exchange/internal/quotes"
)

var failures int

func check(ok bool, format string, args ...any) {
	mark := "OK  "
	if !ok {
		mark = "FALHA"
		failures++
	}
	fmt.Printf("  [%s] %s\n", mark, fmt.Sprintf(format, args...))
}

type symbolLog struct {
	trades     int
	ids        map[string]domain.Trade
	seqs       map[int64]bool
	maxSeq     int64
	last       domain.Trade
	duplicates int
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	db, err := pgxpool.New(ctx, platform.Env("DATABASE_URL", "postgres://exchange:exchange@localhost:5432/exchange"))
	must(err)
	rdb := redis.NewClient(&redis.Options{Addr: platform.Env("REDIS_ADDR", "localhost:6379")})

	logs := readTrades(ctx)
	symbols := make([]string, 0, len(logs))
	for s := range logs {
		symbols = append(symbols, s)
	}
	sort.Strings(symbols)

	fmt.Println("1. Log de negociações (tópico trades)")
	total, dups := 0, 0
	for _, s := range symbols {
		l := logs[s]
		total += len(l.ids)
		dups += l.duplicates
		check(int64(len(l.seqs)) == l.maxSeq, "%-5s %6d negociações, seq 1..%d sem lacunas (%d republicadas com o mesmo ID)", s, len(l.ids), l.maxSeq, l.duplicates)
	}

	fmt.Println("2. Liquidação (PostgreSQL)")
	for _, s := range symbols {
		var n, maxSeq int64
		must(db.QueryRow(ctx, `SELECT count(*), coalesce(max(seq), 0) FROM settled_trades WHERE symbol = $1 AND trade_id NOT LIKE 'test-%'`, s).Scan(&n, &maxSeq))
		check(n == int64(len(logs[s].ids)) && maxSeq == logs[s].maxSeq, "%-5s %6d liquidadas uma única vez (log: %d)", s, n, len(logs[s].ids))
	}

	fmt.Println("3. Cotação (Redis) igual à última negociação do log")
	for _, s := range symbols {
		q, ok, err := quotes.Get(ctx, rdb, s)
		last := logs[s].last
		check(err == nil && ok && q.Seq == last.Seq && q.Price == last.Price,
			"%-5s Redis: seq %d preço %d | log: seq %d preço %d", s, q.Seq, q.Price, last.Seq, last.Price)
	}

	fmt.Println("4. Carteiras")
	var negative int
	must(db.QueryRow(ctx, `SELECT count(*) FROM wallets WHERE available < 0 OR locked < 0`).Scan(&negative))
	check(negative == 0, "%d carteiras com saldo negativo", negative)

	rows, err := db.Query(ctx, `
		SELECT s.asset, s.total, coalesce(sum(w.available + w.locked), 0)
		FROM asset_supply s LEFT JOIN wallets w ON w.asset = s.asset AND w.user_id NOT LIKE 'test-%'
		GROUP BY s.asset, s.total ORDER BY s.asset`)
	must(err)
	for rows.Next() {
		var asset string
		var supply, now float64
		must(rows.Scan(&asset, &supply, &now))
		check(supply == now, "%-5s oferta inicial %.0f, soma atual %.0f", asset, supply, now)
	}
	rows.Close()

	var mismatched int
	must(db.QueryRow(ctx, `
		WITH reserved AS (
			SELECT user_id, CASE WHEN side = 'BUY' THEN 'BRL' ELSE symbol END AS asset,
			       sum(CASE WHEN side = 'BUY' THEN price * (qty - filled_qty) ELSE qty - filled_qty END) AS amount
			FROM orders GROUP BY 1, 2
		)
		SELECT count(*) FROM wallets w LEFT JOIN reserved r USING (user_id, asset)
		WHERE w.locked <> coalesce(r.amount, 0) AND w.user_id NOT LIKE 'test-%'`).Scan(&mismatched))
	check(mismatched == 0, "saldo bloqueado = reservas das ordens abertas (%d carteiras divergentes)", mismatched)

	var backlog int
	must(db.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&backlog))
	check(backlog == 0, "outbox vazio (%d eventos pendentes)", backlog)

	fmt.Printf("\n%d negociações no log, %d cópias republicadas descartadas pelos consumidores.\n", total, dups)
	if failures > 0 {
		fmt.Printf("%d verificações falharam.\n", failures)
		os.Exit(1)
	}
	fmt.Println("Todos os invariantes valem.")
}

// readTrades lê o tópico trades inteiro, do início até o fim atual.
func readTrades(ctx context.Context) map[string]*symbolLog {
	cl, err := kgo.NewClient(kgo.SeedBrokers(platform.Brokers()...), kgo.ConsumeTopics(domain.TopicTrades),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	must(err)
	defer cl.Close()
	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, domain.TopicTrades)
	must(err)
	remaining := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) {
		if o.Offset > 0 {
			remaining[o.Partition] = o.Offset
		}
	})

	logs := map[string]*symbolLog{}
	for len(remaining) > 0 {
		fetches := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			must(fmt.Errorf("tempo esgotado lendo o tópico trades: %w", err))
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			if end, ok := remaining[rec.Partition]; ok && rec.Offset >= end-1 {
				delete(remaining, rec.Partition)
			}
			var t domain.Trade
			if json.Unmarshal(rec.Value, &t) != nil {
				return
			}
			l := logs[t.Symbol]
			if l == nil {
				l = &symbolLog{ids: map[string]domain.Trade{}, seqs: map[int64]bool{}}
				logs[t.Symbol] = l
			}
			if prev, seen := l.ids[t.ID]; seen {
				if prev != t {
					fmt.Printf("  [FALHA] %s republicada com conteúdo diferente\n", t.ID)
					failures++
				}
				l.duplicates++
				return
			}
			l.ids[t.ID] = t
			l.seqs[t.Seq] = true
			if t.Seq > l.maxSeq {
				l.maxSeq, l.last = t.Seq, t
			}
		})
	}
	return logs
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "erro:", err)
		os.Exit(2)
	}
}
