package orders

import (
	"context"
	"crypto/subtle"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/equipe-sd/exchange/internal/auth"
	"github.com/equipe-sd/exchange/internal/domain"
	"github.com/equipe-sd/exchange/internal/platform"
)

var (
	ordersAccepted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "orders_accepted_total", Help: "Ordens aceitas (reserva feita e evento no outbox).",
	})
	ordersRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "orders_rejected_total", Help: "Ordens recusadas por motivo.",
	}, []string{"reason"})
)

var idempotencyKeyRe = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,64}$`)

type API struct {
	Store        *Store
	Signer       *auth.Signer
	Backlog      *Backlog
	MaxBacklog   int64
	DemoPassword string
}

func (a *API) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /auth/token", deadline(a.token))
	mux.HandleFunc("POST /orders", deadline(a.Signer.Require(a.placeOrder)))
	mux.HandleFunc("GET /orders/{id}", deadline(a.Signer.Require(a.getOrder)))
	mux.HandleFunc("GET /wallet", deadline(a.Signer.Require(a.wallet)))
}

// deadline limita o tempo de cada requisição no banco. Com o PostgreSQL
// inalcançável (partição de rede), a resposta é um 503 em 3 s, em vez de a
// conexão ficar presa até o timeout do gateway.
func deadline(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		next(w, r.WithContext(ctx))
	}
}

// token é um emissor de tokens de demonstração: qualquer usuário cadastrado
// com a senha de demonstração (DEMO_PASSWORD). Num ambiente real isso seria
// um provedor OIDC; o resto do sistema só depende do JWT.
func (a *API) token(w http.ResponseWriter, r *http.Request) {
	var req struct {
		UserID   string `json:"user_id"`
		Password string `json:"password"`
	}
	if err := platform.DecodeJSON(r, &req); err != nil {
		platform.Error(w, http.StatusBadRequest, "JSON inválido")
		return
	}
	exists, err := a.Store.UserExists(r.Context(), req.UserID)
	if err != nil {
		platform.Error(w, http.StatusServiceUnavailable, "banco indisponível")
		return
	}
	if !exists || subtle.ConstantTimeCompare([]byte(req.Password), []byte(a.DemoPassword)) != 1 {
		platform.Error(w, http.StatusUnauthorized, "usuário ou senha inválidos")
		return
	}
	tok, err := a.Signer.Issue(req.UserID, time.Now())
	if err != nil {
		platform.Error(w, http.StatusInternalServerError, "falha ao emitir token")
		return
	}
	platform.WriteJSON(w, http.StatusOK, map[string]any{"access_token": tok, "token_type": "Bearer", "expires_in": 3600})
}

func (a *API) placeOrder(w http.ResponseWriter, r *http.Request) {
	// Load shedding: com o Kafka fora, o outbox cresce. Acima do limite é
	// melhor recusar do que prometer uma execução sem prazo.
	if a.MaxBacklog > 0 && a.Backlog.Value() > a.MaxBacklog {
		ordersRejected.WithLabelValues("backlog").Inc()
		w.Header().Set("Retry-After", "5")
		platform.Error(w, http.StatusServiceUnavailable, "fila de publicação cheia, tente de novo em instantes")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if !idempotencyKeyRe.MatchString(key) {
		ordersRejected.WithLabelValues("idempotency_key").Inc()
		platform.Error(w, http.StatusBadRequest, "cabeçalho Idempotency-Key obrigatório (1 a 64 caracteres)")
		return
	}
	var req struct {
		Symbol string      `json:"symbol"`
		Side   domain.Side `json:"side"`
		Price  int64       `json:"price"`
		Qty    int64       `json:"qty"`
	}
	if err := platform.DecodeJSON(r, &req); err != nil {
		platform.Error(w, http.StatusBadRequest, "JSON inválido")
		return
	}
	o := domain.Order{Symbol: req.Symbol, Side: req.Side, Price: req.Price, Qty: req.Qty}
	if err := o.Validate(); err != nil {
		ordersRejected.WithLabelValues("validation").Inc()
		platform.Error(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	v, created, err := a.Store.Place(r.Context(), auth.User(r.Context()), key, o)
	switch {
	case errors.Is(err, ErrInsufficientFunds):
		ordersRejected.WithLabelValues("funds").Inc()
		platform.Error(w, http.StatusUnprocessableEntity, err.Error())
	case err != nil:
		ordersRejected.WithLabelValues("database").Inc()
		slog.Error("falha ao gravar ordem", "err", err)
		platform.Error(w, http.StatusServiceUnavailable, "banco indisponível")
	case !created:
		platform.WriteJSON(w, http.StatusOK, v)
	default:
		ordersAccepted.Inc()
		w.Header().Set("Location", "/api/orders/"+v.ID)
		platform.WriteJSON(w, http.StatusAccepted, v)
	}
}

func (a *API) getOrder(w http.ResponseWriter, r *http.Request) {
	v, err := a.Store.Get(r.Context(), auth.User(r.Context()), r.PathValue("id"))
	switch {
	case errors.Is(err, ErrNotFound):
		platform.Error(w, http.StatusNotFound, err.Error())
	case err != nil:
		platform.Error(w, http.StatusServiceUnavailable, "banco indisponível")
	default:
		platform.WriteJSON(w, http.StatusOK, v)
	}
}

func (a *API) wallet(w http.ResponseWriter, r *http.Request) {
	b, err := a.Store.Wallet(r.Context(), auth.User(r.Context()))
	if err != nil {
		platform.Error(w, http.StatusServiceUnavailable, "banco indisponível")
		return
	}
	platform.WriteJSON(w, http.StatusOK, map[string]any{"user_id": auth.User(r.Context()), "balances": b})
}
