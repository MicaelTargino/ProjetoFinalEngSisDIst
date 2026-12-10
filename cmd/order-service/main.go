// order-service: recebe ordens (REST), reserva saldo, grava no outbox,
// publica no Kafka (relay) e liquida as negociações (consumidor de trades).
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/equipe-sd/exchange/internal/auth"
	"github.com/equipe-sd/exchange/internal/domain"
	"github.com/equipe-sd/exchange/internal/kafkax"
	"github.com/equipe-sd/exchange/internal/orders"
	"github.com/equipe-sd/exchange/internal/platform"
)

func main() {
	platform.Healthcheck()
	log := platform.Logger("order-service")
	if err := run(); err != nil {
		log.Error("encerrando com erro", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := platform.SignalContext()
	defer stop()

	signer, err := auth.NewSigner(os.Getenv("JWT_SECRET"), time.Hour)
	if err != nil {
		return err
	}
	cfg, err := pgxpool.ParseConfig(platform.Env("DATABASE_URL", "postgres://exchange:exchange@localhost:5432/exchange"))
	if err != nil {
		return err
	}
	cfg.MaxConns = int32(platform.EnvInt("DB_MAX_CONNS", 20))
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()

	producer, err := kafkax.Producer()
	if err != nil {
		return err
	}
	defer producer.Close()
	settlement, err := kafkax.GroupConsumer("settlement", domain.TopicTrades)
	if err != nil {
		return err
	}
	defer settlement.Close()

	store := orders.NewStore(db)
	backlog := &orders.Backlog{Store: store}
	go backlog.Run(ctx)
	go (&orders.Relay{DB: db, Kafka: producer}).Run(ctx)
	go orders.Settlement(ctx, store, settlement)

	mux := http.NewServeMux()
	(&orders.API{
		Store: store, Signer: signer, Backlog: backlog,
		MaxBacklog:   int64(platform.EnvInt("MAX_OUTBOX_BACKLOG", 5000)),
		DemoPassword: platform.Env("DEMO_PASSWORD", "demo"),
	}).Routes(mux)

	slog.Info("order-service no ar")
	return platform.Serve(ctx, mux, func() bool {
		pctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return db.Ping(pctx) == nil
	})
}
