// naive-service: grupo de controle do experimento de atualização perdida.
package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/equipe-sd/exchange/internal/naive"
	"github.com/equipe-sd/exchange/internal/platform"
)

func main() {
	platform.Healthcheck()
	log := platform.Logger("naive-service")
	if err := run(); err != nil {
		log.Error("encerrando com erro", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := platform.SignalContext()
	defer stop()

	cfg, err := pgxpool.ParseConfig(platform.Env("DATABASE_URL", "postgres://exchange:exchange@localhost:5432/exchange"))
	if err != nil {
		return err
	}
	cfg.MaxConns = int32(platform.EnvInt("DB_MAX_CONNS", 10))
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()

	mux := http.NewServeMux()
	(&naive.API{DB: db, Think: time.Duration(platform.EnvInt("NAIVE_THINK_MS", 2)) * time.Millisecond}).Routes(mux)

	slog.Info("naive-service no ar")
	return platform.Serve(ctx, mux, nil)
}
