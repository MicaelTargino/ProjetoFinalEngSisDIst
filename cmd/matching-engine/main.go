// matching-engine: consome o tópico orders como consumer group (um dono por
// partição, ADR-001), casa as ordens e publica as negociações em trades.
//
// Ao receber uma partição, a instância relê o log desde o início: até o
// offset confirmado pelo dono anterior o replay é silencioso (só reconstrói o
// livro), e dali em diante as negociações são publicadas (ADR-004).
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/equipe-sd/exchange/internal/domain"
	"github.com/equipe-sd/exchange/internal/engine"
	"github.com/equipe-sd/exchange/internal/kafkax"
	"github.com/equipe-sd/exchange/internal/platform"
)

var (
	processed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "engine_orders_processed_total", Help: "Ordens processadas por modo (live, replay, duplicate, invalid).",
	}, []string{"mode"})
	emitted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "engine_trades_emitted_total", Help: "Negociações publicadas no tópico trades.",
	})
	owned = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "engine_owned_partitions", Help: "Partições do tópico orders que esta instância possui.",
	})
	wait = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "engine_order_wait_seconds",
		Help:    "Tempo entre a ordem entrar no tópico orders e ser casada pelo motor.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
	})
	assignments = promauto.NewCounter(prometheus.CounterOpts{
		Name: "engine_partition_assignments_total", Help: "Partições recebidas (inclui as de failover).",
	})
)

// state guarda as partições desta instância. Os callbacks do grupo e o loop
// de processamento rodam em goroutines diferentes, daí o mutex.
type state struct {
	mu       sync.Mutex
	parts    map[int32]*engine.Partition
	assigned map[int32]time.Time // quando a partição chegou (para medir o replay)
}

// adjust é chamado depois que o grupo busca os offsets confirmados das
// partições recém-recebidas: guarda o offset como limite do replay e manda o
// consumo começar do início do log.
func (s *state) adjust(_ context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for p, off := range offsets[domain.TopicOrders] {
		committed := off.EpochOffset().Offset // negativo = nada confirmado ainda
		s.parts[p] = engine.NewPartition(p, committed)
		s.assigned[p] = time.Now()
		offsets[domain.TopicOrders][p] = kgo.NewOffset().AtStart()
		assignments.Inc()
		slog.Info("partição recebida", "partition", p, "replay_until", max(committed, 0))
	}
	owned.Set(float64(len(s.parts)))
	return offsets, nil
}

func (s *state) drop(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range lost[domain.TopicOrders] {
		delete(s.parts, p)
		slog.Info("partição liberada", "partition", p)
	}
	owned.Set(float64(len(s.parts)))
}

func (s *state) assignedAt(p int32) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.assigned[p]
}

func (s *state) get(p int32) *engine.Partition {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.parts[p]
}

func main() {
	platform.Healthcheck()
	log := platform.Logger("matching-engine")
	if err := run(); err != nil {
		log.Error("encerrando com erro", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := platform.SignalContext()
	defer stop()

	st := &state{parts: map[int32]*engine.Partition{}, assigned: map[int32]time.Time{}}
	cl, err := kafkax.GroupConsumer("matching-engine", domain.TopicOrders,
		kgo.AdjustFetchOffsetsFn(st.adjust),
		kgo.OnPartitionsRevoked(st.drop),
		kgo.OnPartitionsLost(st.drop),
	)
	if err != nil {
		return err
	}
	// Close sai do grupo na hora: num docker stop o rebalance é imediato.
	// Num kill -9, o grupo só percebe depois do session timeout (6 s).
	defer cl.Close()

	go loop(ctx, cl, st)

	slog.Info("matching-engine no ar")
	return platform.Serve(ctx, http.NewServeMux(), nil)
}

func loop(ctx context.Context, cl *kgo.Client, st *state) {
	for ctx.Err() == nil {
		fetches := cl.PollRecords(ctx, 2000)
		fetches.EachError(func(_ string, p int32, err error) {
			if ctx.Err() == nil {
				slog.Warn("erro ao consumir orders", "partition", p, "err", err)
			}
		})

		var out []*kgo.Record
		commits := map[int32]kgo.EpochOffset{}
		fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
			part := st.get(ftp.Partition)
			if part == nil || len(ftp.Records) == 0 {
				return
			}
			for _, rec := range ftp.Records {
				var o domain.Order
				if err := json.Unmarshal(rec.Value, &o); err != nil {
					processed.WithLabelValues(engine.Invalid.String()).Inc()
					continue
				}
				trades, res := part.Apply(rec.Offset, rec.Timestamp.UnixMilli(), o)
				processed.WithLabelValues(res.String()).Inc()
				if res != engine.Live {
					continue
				}
				wait.Observe(time.Since(rec.Timestamp).Seconds())
				for _, t := range trades {
					v, _ := json.Marshal(t)
					out = append(out, &kgo.Record{Topic: domain.TopicTrades, Key: []byte(t.Symbol), Value: v})
				}
			}
			// Só confirma o que já passou do ponto de replay: confirmar um
			// offset do replay faria o offset do grupo andar para trás.
			last := ftp.Records[len(ftp.Records)-1]
			first := ftp.Records[0]
			if r := part.ReplayUntil(); r > 0 && first.Offset < r && last.Offset+1 >= r {
				slog.Info("replay concluído", "partition", ftp.Partition, "orders", r,
					"seconds", time.Since(st.assignedAt(ftp.Partition)).Seconds())
			}
			if last.Offset+1 >= part.ReplayUntil() {
				commits[ftp.Partition] = kgo.EpochOffset{Epoch: last.LeaderEpoch, Offset: last.Offset + 1}
			}
		})

		if err := publish(ctx, cl, out); err != nil {
			if ctx.Err() != nil {
				return // desligando: o offset não foi confirmado, a próxima dona republica
			}
			// Sem publicar não se confirma: sai e deixa outra instância
			// assumir e republicar com os mesmos IDs.
			slog.Error("falha ao publicar negociações; encerrando", "err", err)
			os.Exit(1)
		}
		emitted.Add(float64(len(out)))
		if len(commits) > 0 {
			cl.CommitOffsetsSync(ctx, map[string]map[int32]kgo.EpochOffset{domain.TopicOrders: commits},
				func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, _ *kmsg.OffsetCommitResponse, err error) {
					if err != nil && ctx.Err() == nil {
						slog.Warn("commit dos offsets falhou", "err", err)
					}
				})
		}
		cl.AllowRebalance()
	}
}

func publish(ctx context.Context, cl *kgo.Client, records []*kgo.Record) error {
	if len(records) == 0 {
		return nil
	}
	pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return cl.ProduceSync(pctx, records...).FirstErr()
}
