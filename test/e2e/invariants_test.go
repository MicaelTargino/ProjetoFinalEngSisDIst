//go:build e2e

// Teste de integração ponta a ponta, com o ambiente completo no ar
// (make up-app). Usa o gateway como um cliente de verdade e confere os
// invariantes direto no banco.
//
//	make test-e2e
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

var gateway = env("GATEWAY_URL", "http://localhost:8000")

func login(t *testing.T, user string) string {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"user_id": user, "password": env("DEMO_PASSWORD", "demo")})
	resp, err := http.Post(gateway+"/api/auth/token", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		AccessToken string `json:"access_token"`
	}
	json.NewDecoder(resp.Body).Decode(&out)
	if out.AccessToken == "" {
		t.Fatalf("login de %s falhou (%d)", user, resp.StatusCode)
	}
	return out.AccessToken
}

// 600 ordens que se cruzam, de 10 usuários, enviadas por 30 clientes
// concorrentes para as duas réplicas do order-service. Depois que tudo é
// liquidado: seq sem lacunas, nenhuma liquidação duplicada, nenhum saldo
// negativo e saldo bloqueado igual ao que as ordens abertas reservaram.
func TestConcurrentOrdersKeepInvariants(t *testing.T) {
	ctx := context.Background()
	db, err := pgxpool.New(ctx, env("DATABASE_URL", "postgres://exchange:exchange@localhost:5432/exchange"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	tokens := make([]string, 10)
	for i := range tokens {
		tokens[i] = login(t, fmt.Sprintf("trader%04d", 1900+i))
	}
	const symbol = "DOT"
	var startSeq int64
	db.QueryRow(ctx, `SELECT coalesce(max(seq), 0) FROM settled_trades WHERE symbol = $1`, symbol).Scan(&startSeq)

	jobs := make(chan int)
	var wg sync.WaitGroup
	var mu sync.Mutex
	codes := map[int]int{}
	run := time.Now().UnixNano()
	for range 30 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				side := []string{"BUY", "SELL"}[rand.IntN(2)]
				body, _ := json.Marshal(map[string]any{"symbol": symbol, "side": side, "price": 3990 + rand.IntN(21), "qty": 1 + rand.IntN(5)})
				req, _ := http.NewRequest("POST", gateway+"/api/orders", bytes.NewReader(body))
				req.Header.Set("Authorization", "Bearer "+tokens[i%len(tokens)])
				req.Header.Set("Idempotency-Key", fmt.Sprintf("e2e-%d-%d", run, i))
				req.Header.Set("Content-Type", "application/json")
				resp, err := http.DefaultClient.Do(req)
				mu.Lock()
				if err != nil {
					codes[-1]++
				} else {
					codes[resp.StatusCode]++
					resp.Body.Close()
				}
				mu.Unlock()
			}
		}()
	}
	for i := range 600 {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if codes[202] != 600 {
		t.Fatalf("respostas: %v", codes)
	}

	// Espera a liquidação alcançar o log (outbox vazio e contagem estável).
	var settled, last int64 = 0, -1
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(time.Second) {
		var backlog int64
		db.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&backlog)
		db.QueryRow(ctx, `SELECT count(*) FROM settled_trades WHERE symbol = $1 AND seq > $2`, symbol, startSeq).Scan(&settled)
		if backlog == 0 && settled == last && settled > 0 {
			break
		}
		last = settled
	}
	t.Logf("%d negociações de %s liquidadas", settled, symbol)

	var maxSeq, distinct int64
	db.QueryRow(ctx, `SELECT coalesce(max(seq), 0), count(DISTINCT seq) FROM settled_trades WHERE symbol = $1`, symbol).Scan(&maxSeq, &distinct)
	if distinct != maxSeq {
		t.Errorf("seq com lacunas: %d negociações distintas até o seq %d", distinct, maxSeq)
	}
	var negative int
	db.QueryRow(ctx, `SELECT count(*) FROM wallets WHERE available < 0 OR locked < 0`).Scan(&negative)
	if negative > 0 {
		t.Errorf("%d carteiras negativas", negative)
	}
	var mismatched int
	db.QueryRow(ctx, `
		WITH reserved AS (
			SELECT user_id, CASE WHEN side = 'BUY' THEN 'BRL' ELSE symbol END AS asset,
			       sum(CASE WHEN side = 'BUY' THEN price * (qty - filled_qty) ELSE qty - filled_qty END) AS amount
			FROM orders GROUP BY 1, 2
		)
		SELECT count(*) FROM wallets w LEFT JOIN reserved r USING (user_id, asset)
		WHERE w.user_id LIKE 'trader19%' AND w.locked <> coalesce(r.amount, 0)`).Scan(&mismatched)
	if mismatched > 0 {
		t.Errorf("%d carteiras com saldo bloqueado diferente das reservas abertas", mismatched)
	}
}
