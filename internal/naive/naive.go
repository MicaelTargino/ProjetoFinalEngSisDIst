// Package naive é o grupo de controle do experimento de atualização perdida.
//
// Cada "negociação" sobe o preço do ativo em 1 centavo. Depois de N
// negociações aceitas, o preço certo é initial_price + N. Duas formas de
// atualizar:
//
//   - naive: lê o preço, calcula e grava (ler-calcular-gravar sem
//     coordenação). Com várias réplicas, uma escrita sobrescreve a outra;
//   - atomic: UPDATE price = price + 1, correto, mas todo ativo passa a
//     disputar a mesma linha do banco (a alternativa descartada no ADR-001).
package naive

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/equipe-sd/exchange/internal/platform"
)

var accepted = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "naive_trades_accepted_total", Help: "Negociações aceitas pelo grupo de controle, por modo.",
}, []string{"mode"})

type API struct {
	DB *pgxpool.Pool
	// Think simula o tempo de processamento entre ler e gravar (padrão 2 ms).
	Think time.Duration
}

func (a *API) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /naive/trades", a.trade)
	mux.HandleFunc("GET /naive/assets/{symbol}", a.asset)
	mux.HandleFunc("POST /naive/assets/{symbol}/reset", a.reset)
}

func (a *API) trade(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Symbol string `json:"symbol"`
		Mode   string `json:"mode"`
	}
	if err := platform.DecodeJSON(r, &req); err != nil {
		platform.Error(w, http.StatusBadRequest, "JSON inválido")
		return
	}
	var err error
	switch req.Mode {
	case "naive":
		err = a.naive(r.Context(), req.Symbol)
	case "atomic":
		_, err = a.DB.Exec(r.Context(), `UPDATE naive_assets SET price = price + 1, trade_count = trade_count + 1 WHERE symbol = $1`, req.Symbol)
	default:
		platform.Error(w, http.StatusBadRequest, "mode deve ser naive ou atomic")
		return
	}
	if err != nil {
		platform.Error(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	accepted.WithLabelValues(req.Mode).Inc()
	w.WriteHeader(http.StatusNoContent)
}

// naive é o erro clássico: o contador de negociações é atômico (para saber
// quantas foram aceitas), mas o preço é calculado a partir de uma leitura
// que pode já estar velha quando a escrita acontece.
func (a *API) naive(ctx context.Context, symbol string) error {
	var price int64
	if err := a.DB.QueryRow(ctx, `SELECT price FROM naive_assets WHERE symbol = $1`, symbol).Scan(&price); err != nil {
		return err
	}
	time.Sleep(a.Think)
	_, err := a.DB.Exec(ctx, `UPDATE naive_assets SET price = $2, trade_count = trade_count + 1 WHERE symbol = $1`, symbol, price+1)
	return err
}

func (a *API) asset(w http.ResponseWriter, r *http.Request) {
	var price, initial, count int64
	err := a.DB.QueryRow(r.Context(), `SELECT price, initial_price, trade_count FROM naive_assets WHERE symbol = $1`,
		r.PathValue("symbol")).Scan(&price, &initial, &count)
	if errors.Is(err, pgx.ErrNoRows) {
		platform.Error(w, http.StatusNotFound, "ativo não existe")
		return
	}
	if err != nil {
		platform.Error(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	expected := initial + count
	platform.WriteJSON(w, http.StatusOK, map[string]int64{
		"price": price, "initial_price": initial, "trades_accepted": count,
		"expected_price": expected, "lost_updates": expected - price,
	})
}

func (a *API) reset(w http.ResponseWriter, r *http.Request) {
	_, err := a.DB.Exec(r.Context(), `UPDATE naive_assets SET price = initial_price, trade_count = 0 WHERE symbol = $1`, r.PathValue("symbol"))
	if err != nil {
		platform.Error(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
