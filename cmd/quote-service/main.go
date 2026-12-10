// quote-service: lado de leitura (CQRS). Projeta o tópico trades no Redis e
// serve as cotações por REST e WebSocket, com cache local quando o Redis cai.
package main

import (
	"log/slog"
	"net/http"
	"os"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/equipe-sd/exchange/internal/domain"
	"github.com/equipe-sd/exchange/internal/kafkax"
	"github.com/equipe-sd/exchange/internal/platform"
	"github.com/equipe-sd/exchange/internal/quotes"
)

func main() {
	platform.Healthcheck()
	log := platform.Logger("quote-service")
	if err := run(); err != nil {
		log.Error("encerrando com erro", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := platform.SignalContext()
	defer stop()

	rdb := redis.NewClient(&redis.Options{Addr: platform.Env("REDIS_ADDR", "localhost:6379")})
	defer rdb.Close()

	consumer, err := kafkax.GroupConsumer("quote-service", domain.TopicTrades)
	if err != nil {
		return err
	}
	defer consumer.Close()

	cache, hub := quotes.NewCache(), quotes.NewHub()
	go quotes.Projector(ctx, rdb, consumer)
	go quotes.Subscriber(ctx, rdb, cache, hub)

	mux := http.NewServeMux()
	(&quotes.API{
		Redis: rdb, Cache: cache, Hub: hub,
		Origins: strings.Split(platform.Env("WS_ALLOWED_ORIGINS", "localhost:*"), ","),
	}).Routes(mux)

	slog.Info("quote-service no ar")
	// Sempre pronto: o serviço continua respondendo (do cache) com o Redis fora.
	return platform.Serve(ctx, mux, nil)
}
