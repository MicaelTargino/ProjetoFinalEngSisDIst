package quotes

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/equipe-sd/exchange/internal/domain"
	"github.com/equipe-sd/exchange/internal/platform"
)

var (
	propagation = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "quote_propagation_seconds",
		Help:    "Tempo entre a ordem que gerou a negociação entrar no Kafka e a cotação chegar à réplica (pronta para os clientes).",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	})
	applied = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "quote_trades_total", Help: "Negociações aplicadas na visão (applied) ou ignoradas pelo seq (stale).",
	}, []string{"result"})
	served = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "quote_reads_total", Help: "Leituras de cotação por origem (redis ou local-cache).",
	}, []string{"source"})
	wsClients = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "quote_ws_clients", Help: "Clientes WebSocket conectados nesta réplica.",
	})
	wsDropped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "quote_ws_dropped_total", Help: "Clientes WebSocket desconectados por estarem lentos (buffer cheio).",
	})
)

// Projector consome o tópico trades e atualiza a visão no Redis. Se o Redis
// cair, ele para e tenta de novo sem confirmar o offset, então nenhuma
// negociação é pulada: quando o Redis volta, a visão alcança o log.
func Projector(ctx context.Context, rdb *redis.Client, cl *kgo.Client) {
	for ctx.Err() == nil {
		fetches := cl.PollRecords(ctx, 1000)
		ok := true
		fetches.EachRecord(func(rec *kgo.Record) {
			if !ok {
				return
			}
			var t domain.Trade
			if err := json.Unmarshal(rec.Value, &t); err != nil {
				slog.Error("negociação ilegível descartada", "offset", rec.Offset, "err", err)
				return
			}
			for attempt := 0; ctx.Err() == nil; attempt++ {
				done, err := Apply(ctx, rdb, t)
				if err == nil {
					applied.WithLabelValues(map[bool]string{true: "applied", false: "stale"}[done]).Inc()
					return
				}
				if attempt%10 == 0 {
					slog.Warn("Redis indisponível; projeção pausada", "err", err)
				}
				time.Sleep(time.Duration(min(attempt+1, 10)) * 100 * time.Millisecond)
			}
			ok = false
		})
		if ok && ctx.Err() == nil {
			if err := cl.CommitUncommittedOffsets(ctx); err != nil {
				slog.Warn("commit dos offsets falhou", "err", err)
			}
		}
		cl.AllowRebalance()
	}
}

// Hub distribui as cotações para os clientes WebSocket desta réplica.
type Hub struct {
	mu      sync.Mutex
	clients map[*client]struct{}
}

type client struct {
	symbols map[string]bool // vazio = todos
	send    chan Quote
}

func NewHub() *Hub { return &Hub{clients: map[*client]struct{}{}} }

// Broadcast nunca bloqueia: se o buffer de um cliente está cheio, ele é
// desconectado (backpressure) para não atrasar os outros.
func (h *Hub) Broadcast(q Quote) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.clients {
		if len(c.symbols) > 0 && !c.symbols[q.Symbol] {
			continue
		}
		select {
		case c.send <- q:
		default:
			delete(h.clients, c)
			close(c.send)
			wsDropped.Inc()
			wsClients.Dec()
		}
	}
}

func (h *Hub) add(c *client) {
	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
	wsClients.Inc()
}

func (h *Hub) remove(c *client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.clients[c]; ok {
		delete(h.clients, c)
		close(c.send)
		wsClients.Dec()
	}
}

// Subscriber escuta o canal Pub/Sub, atualiza o cache local e repassa para o
// Hub. O go-redis reconecta sozinho se o Redis cair.
func Subscriber(ctx context.Context, rdb *redis.Client, cache *Cache, hub *Hub) {
	sub := rdb.Subscribe(ctx, Channel)
	defer sub.Close()
	ch := sub.Channel(redis.WithChannelSize(1024))
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			q, err := decode(msg.Payload)
			if err != nil {
				continue
			}
			if cache.Put(q) {
				propagation.Observe(time.Since(time.UnixMilli(q.ExecutedAt)).Seconds())
				hub.Broadcast(q)
			}
		}
	}
}

// API expõe GET /quotes, GET /quotes/{symbol} e o WebSocket /ws.
type API struct {
	Redis   *redis.Client
	Cache   *Cache
	Hub     *Hub
	Origins []string
}

func (a *API) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /quotes", a.list)
	mux.HandleFunc("GET /quotes/{symbol}", a.get)
	mux.HandleFunc("GET /ws", a.ws)
}

// get é AP: com o Redis fora, responde 200 com o último valor conhecido e
// avisa no cabeçalho que ele pode estar desatualizado.
func (a *API) get(w http.ResponseWriter, r *http.Request) {
	symbol := strings.ToUpper(r.PathValue("symbol"))
	ctx, cancel := context.WithTimeout(r.Context(), 200*time.Millisecond)
	defer cancel()
	q, ok, err := Get(ctx, a.Redis, symbol)
	if err == nil {
		if !ok {
			platform.Error(w, http.StatusNotFound, "ativo sem negociações")
			return
		}
		a.Cache.Put(q)
		served.WithLabelValues("redis").Inc()
		w.Header().Set("X-Quote-Source", "redis")
		platform.WriteJSON(w, http.StatusOK, q)
		return
	}
	q, ok = a.Cache.Get(symbol)
	if !ok {
		platform.Error(w, http.StatusServiceUnavailable, "cotação indisponível")
		return
	}
	served.WithLabelValues("local-cache").Inc()
	w.Header().Set("X-Quote-Source", "local-cache")
	w.Header().Set("X-Quote-Stale", "true")
	platform.WriteJSON(w, http.StatusOK, q)
}

func (a *API) list(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 300*time.Millisecond)
	defer cancel()
	symbols, err := Symbols(ctx, a.Redis)
	var out []Quote
	if err == nil {
		for _, s := range symbols {
			q, ok, gerr := Get(ctx, a.Redis, s)
			if gerr != nil {
				err = gerr
				break
			}
			if ok {
				out = append(out, q)
			}
		}
	}
	if err != nil {
		out = a.Cache.All()
		served.WithLabelValues("local-cache").Inc()
		w.Header().Set("X-Quote-Source", "local-cache")
		w.Header().Set("X-Quote-Stale", "true")
	} else {
		served.WithLabelValues("redis").Inc()
		w.Header().Set("X-Quote-Source", "redis")
	}
	slices.SortFunc(out, func(x, y Quote) int { return strings.Compare(x.Symbol, y.Symbol) })
	if out == nil {
		out = []Quote{}
	}
	platform.WriteJSON(w, http.StatusOK, out)
}

// ws: /ws?symbols=BTC,ETH (sem parâmetro = todos). Envia primeiro o que está
// no cache local e depois cada cotação nova.
func (a *API) ws(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: a.Origins})
	if err != nil {
		return
	}
	defer conn.CloseNow()

	c := &client{symbols: map[string]bool{}, send: make(chan Quote, 64)}
	for s := range strings.SplitSeq(r.URL.Query().Get("symbols"), ",") {
		if s = strings.ToUpper(strings.TrimSpace(s)); s != "" {
			c.symbols[s] = true
		}
	}
	a.Hub.add(c)
	defer a.Hub.remove(c)

	ctx := conn.CloseRead(r.Context()) // o cliente só recebe
	write := func(q Quote) error {
		wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		b, _ := json.Marshal(q)
		return conn.Write(wctx, websocket.MessageText, b)
	}
	for _, q := range a.Cache.All() {
		if len(c.symbols) == 0 || c.symbols[q.Symbol] {
			if write(q) != nil {
				return
			}
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case q, ok := <-c.send:
			if !ok {
				conn.Close(websocket.StatusPolicyViolation, "cliente lento")
				return
			}
			if write(q) != nil {
				return
			}
		}
	}
}
