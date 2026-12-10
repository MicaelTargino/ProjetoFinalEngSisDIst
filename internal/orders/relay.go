package orders

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/equipe-sd/exchange/internal/domain"
)

var (
	outboxBacklog = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "outbox_backlog", Help: "Eventos no outbox ainda não publicados no Kafka.",
	})
	outboxPublished = promauto.NewCounter(prometheus.CounterOpts{
		Name: "outbox_published_total", Help: "Eventos do outbox publicados no Kafka.",
	})
	settled = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "settlement_trades_total", Help: "Negociações liquidadas (applied), descartadas como duplicata ou enviadas para a DLQ (dead_letter).",
	}, []string{"result"})
)

// Relay publica o outbox no Kafka. Cada réplica roda um relay; FOR UPDATE
// SKIP LOCKED faz duas réplicas pegarem lotes diferentes. A entrega é
// at-least-once: se o processo cai depois de publicar e antes de apagar, o
// lote é publicado de novo e o motor descarta pelo ID da ordem.
type Relay struct {
	DB       *pgxpool.Pool
	Kafka    *kgo.Client
	Interval time.Duration // polling (padrão 20 ms)
	Batch    int
}

func (r *Relay) Run(ctx context.Context) {
	if r.Interval == 0 {
		r.Interval = 20 * time.Millisecond
	}
	if r.Batch == 0 {
		r.Batch = 500
	}
	for ctx.Err() == nil {
		n, err := r.publishBatch(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Warn("relay do outbox falhou; nova tentativa em 1s", "err", err)
			sleep(ctx, time.Second)
			continue
		}
		if n < r.Batch {
			sleep(ctx, r.Interval)
		}
	}
}

func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `SELECT id, topic, key, payload FROM outbox ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, r.Batch)
	if err != nil {
		return 0, err
	}
	var ids []int64
	var records []*kgo.Record
	for rows.Next() {
		var id int64
		var topic, key string
		var payload json.RawMessage
		if err := rows.Scan(&id, &topic, &key, &payload); err != nil {
			return 0, err
		}
		ids = append(ids, id)
		records = append(records, &kgo.Record{Topic: topic, Key: []byte(key), Value: payload})
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(records) == 0 {
		return 0, nil
	}
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := r.Kafka.ProduceSync(pctx, records...).FirstErr(); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	outboxPublished.Add(float64(len(ids)))
	return len(ids), nil
}

// Backlog mede o outbox periodicamente. O valor alimenta a métrica e o
// load shedding da API (ADR-001: acima do limite, a API devolve 503).
type Backlog struct {
	Store *Store
	value atomic.Int64
}

func (b *Backlog) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if n, err := b.Store.OutboxBacklog(ctx); err == nil {
			b.value.Store(n)
			outboxBacklog.Set(float64(n))
		}
		sleep(ctx, 500*time.Millisecond)
	}
}

func (b *Backlog) Value() int64 { return b.value.Load() }

// Settlement consome o tópico trades e liquida as negociações no banco, um
// lote por poll. O offset só é confirmado depois que o lote foi aplicado.
func Settlement(ctx context.Context, store *Store, cl *kgo.Client) {
	for ctx.Err() == nil {
		fetches := cl.PollRecords(ctx, 1000)
		fetches.EachError(func(t string, p int32, err error) {
			if ctx.Err() == nil {
				slog.Warn("erro ao consumir trades", "partition", p, "err", err)
			}
		})
		var trades []domain.Trade
		var raw [][]byte
		fetches.EachRecord(func(rec *kgo.Record) {
			var t domain.Trade
			if err := json.Unmarshal(rec.Value, &t); err != nil {
				slog.Error("negociação ilegível descartada", "offset", rec.Offset, "err", err)
				return
			}
			trades = append(trades, t)
			raw = append(raw, rec.Value)
		})
		if settleAll(ctx, store, trades, raw) && ctx.Err() == nil {
			if err := cl.CommitUncommittedOffsets(ctx); err != nil {
				slog.Warn("commit dos offsets de trades falhou", "err", err)
			}
		}
		cl.AllowRebalance()
	}
}

// settleAll tenta o lote inteiro. Erro transitório (banco fora, deadlock):
// tenta de novo. Erro permanente: refaz uma a uma para isolar a negociação
// problemática, que vai para a DLQ sem travar as outras.
func settleAll(ctx context.Context, store *Store, trades []domain.Trade, raw [][]byte) bool {
	for attempt := 0; ctx.Err() == nil; attempt++ {
		n, err := store.SettleBatch(ctx, trades)
		if err == nil {
			settled.WithLabelValues("applied").Add(float64(n))
			settled.WithLabelValues("duplicate").Add(float64(len(trades) - n))
			return true
		}
		if permanent(err) {
			return settleOneByOne(ctx, store, trades, raw)
		}
		slog.Warn("liquidação do lote falhou; nova tentativa", "trades", len(trades), "attempt", attempt, "err", err)
		sleep(ctx, time.Duration(min(attempt+1, 10))*200*time.Millisecond)
	}
	return false
}

func settleOneByOne(ctx context.Context, store *Store, trades []domain.Trade, raw [][]byte) bool {
	for i, t := range trades {
		for attempt := 0; ; attempt++ {
			if ctx.Err() != nil {
				return false
			}
			applied, err := store.Settle(ctx, t)
			if err == nil {
				settled.WithLabelValues(map[bool]string{true: "applied", false: "duplicate"}[applied]).Inc()
				break
			}
			if permanent(err) {
				if derr := store.DeadLetter(ctx, raw[i], t.ID, err); derr == nil {
					settled.WithLabelValues("dead_letter").Inc()
					slog.Error("negociação enviada para a DLQ", "trade", t.ID, "err", err)
					break
				}
			}
			slog.Warn("liquidação falhou; nova tentativa", "trade", t.ID, "attempt", attempt, "err", err)
			sleep(ctx, time.Duration(min(attempt+1, 10))*200*time.Millisecond)
		}
	}
	return true
}

// permanent diz se o erro não some com uma nova tentativa: violação de
// integridade (classe 23 do SQLSTATE: CHECK, chave estrangeira, NOT NULL) ou
// negociação que aponta para uma ordem inexistente.
func permanent(err error) bool {
	var pgErr *pgconn.PgError
	return errors.Is(err, ErrNotFound) || (errors.As(err, &pgErr) && strings.HasPrefix(pgErr.Code, "23"))
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
