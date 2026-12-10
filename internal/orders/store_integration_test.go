//go:build integration

// Testes com PostgreSQL real (o esquema de migrations/ precisa estar aplicado):
//
//	TEST_DATABASE_URL=postgres://exchange:exchange@localhost:5432/exchange go test -tags integration ./internal/orders
package orders

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/equipe-sd/exchange/internal/domain"
)

func testStore(t *testing.T) (*Store, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL não definido")
	}
	db, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return NewStore(db), db
}

// newUser cria um usuário isolado para o teste, com saldo inicial.
func newUser(t *testing.T, db *pgxpool.Pool, balances map[string]int64) string {
	t.Helper()
	id := "test-" + uuid.NewString()[:8]
	ctx := context.Background()
	if _, err := db.Exec(ctx, `INSERT INTO users (id, name) VALUES ($1, $1)`, id); err != nil {
		t.Fatal(err)
	}
	for asset, amount := range balances {
		if _, err := db.Exec(ctx, `INSERT INTO wallets (user_id, asset, available) VALUES ($1, $2, $3)`, id, asset, amount); err != nil {
			t.Fatal(err)
		}
	}
	return id
}

func balance(t *testing.T, db *pgxpool.Pool, user, asset string) (available, locked int64) {
	t.Helper()
	err := db.QueryRow(context.Background(), `SELECT available, locked FROM wallets WHERE user_id = $1 AND asset = $2`, user, asset).Scan(&available, &locked)
	if err != nil {
		t.Fatalf("%s/%s: %v", user, asset, err)
	}
	return
}

// 200 ordens simultâneas de R$ 10,00 para quem só tem R$ 500,00: exatamente
// 50 podem ser aceitas, e o saldo nunca fica negativo.
func TestConcurrentReservationsNeverOverspend(t *testing.T) {
	store, db := testStore(t)
	user := newUser(t, db, map[string]int64{"BRL": 50_000})

	var wg sync.WaitGroup
	var mu sync.Mutex
	accepted, refused := 0, 0
	for i := range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o := domain.Order{Symbol: "BTC", Side: domain.Buy, Price: 1000, Qty: 1}
			_, _, err := store.Place(context.Background(), user, fmt.Sprintf("k%d", i), o)
			mu.Lock()
			defer mu.Unlock()
			switch err {
			case nil:
				accepted++
			case ErrInsufficientFunds:
				refused++
			default:
				t.Errorf("erro inesperado: %v", err)
			}
		}()
	}
	wg.Wait()

	if accepted != 50 || refused != 150 {
		t.Fatalf("aceitas=%d recusadas=%d, esperado 50 e 150", accepted, refused)
	}
	if avail, locked := balance(t, db, user, "BRL"); avail != 0 || locked != 50_000 {
		t.Fatalf("available=%d locked=%d", avail, locked)
	}
	// O evento pode já ter sido publicado (e apagado do outbox) por um relay
	// rodando; o que importa é que ordem e evento entraram juntos.
	var orders, events int
	db.QueryRow(context.Background(), `SELECT count(*) FROM orders WHERE user_id = $1`, user).Scan(&orders)
	db.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE payload->>'user_id' = $1`, user).Scan(&events)
	if orders != 50 || events > 50 {
		t.Fatalf("%d ordens e %d eventos no outbox", orders, events)
	}
}

func TestIdempotencyKeyReservesOnce(t *testing.T) {
	store, db := testStore(t)
	user := newUser(t, db, map[string]int64{"BRL": 100_000})
	o := domain.Order{Symbol: "ETH", Side: domain.Buy, Price: 500, Qty: 10}

	var wg sync.WaitGroup
	ids := make([]string, 20)
	created := make([]bool, 20)
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, c, err := store.Place(context.Background(), user, "mesma-chave", o)
			if err != nil {
				t.Error(err)
			}
			ids[i], created[i] = v.ID, c
		}()
	}
	wg.Wait()

	n := 0
	for i := range ids {
		if ids[i] != ids[0] {
			t.Fatalf("IDs diferentes para a mesma chave: %s e %s", ids[0], ids[i])
		}
		if created[i] {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d requisições criaram ordem, esperado 1", n)
	}
	if avail, locked := balance(t, db, user, "BRL"); avail != 95_000 || locked != 5_000 {
		t.Fatalf("reservou mais de uma vez: available=%d locked=%d", avail, locked)
	}
}

// Comprador com limite de R$ 12,00 compra 10 a R$ 10,00 de quem estava no
// livro: paga R$ 100,00 e recebe de volta os R$ 20,00 reservados a mais.
func TestSettlementIsCorrectAndIdempotent(t *testing.T) {
	store, db := testStore(t)
	ctx := context.Background()
	buyer := newUser(t, db, map[string]int64{"BRL": 20_000})
	seller := newUser(t, db, map[string]int64{"SOL": 50})

	// Ordens e reservas gravadas direto, sem outbox: este teste faz o papel do
	// motor, e um motor de verdade rodando não pode executá-las de novo.
	buy := placeWithoutOutbox(t, db, buyer, domain.Order{Symbol: "SOL", Side: domain.Buy, Price: 1200, Qty: 10})
	sell := placeWithoutOutbox(t, db, seller, domain.Order{Symbol: "SOL", Side: domain.Sell, Price: 1000, Qty: 30})
	trade := domain.Trade{
		ID: "test-" + uuid.NewString(), Symbol: "SOL", Seq: time.Now().UnixNano(), Price: 1000, Qty: 10,
		BuyOrderID: buy, SellOrderID: sell, BuyerID: buyer, SellerID: seller,
		TakerSide: domain.Buy, ExecutedAt: time.Now().UnixMilli(),
	}
	for i, want := range []bool{true, false, false} {
		applied, err := store.Settle(ctx, trade)
		if err != nil || applied != want {
			t.Fatalf("liquidação %d: applied=%v err=%v", i+1, applied, err)
		}
	}

	checks := []struct {
		user, asset           string
		wantAvail, wantLocked int64
	}{
		{buyer, "BRL", 20_000 - 12_000 + 2_000, 0},
		{buyer, "SOL", 10, 0},
		{seller, "SOL", 20, 20},
		{seller, "BRL", 10_000, 0},
	}
	for _, c := range checks {
		if a, l := balance(t, db, c.user, c.asset); a != c.wantAvail || l != c.wantLocked {
			t.Errorf("%s/%s: available=%d locked=%d, esperado %d/%d", c.user, c.asset, a, l, c.wantAvail, c.wantLocked)
		}
	}
	b, _ := store.Get(ctx, buyer, buy)
	s, _ := store.Get(ctx, seller, sell)
	if b.Status != "FILLED" || s.Status != "PARTIALLY_FILLED" || s.FilledQty != 10 {
		t.Fatalf("status: compra=%s venda=%s (%d)", b.Status, s.Status, s.FilledQty)
	}
}

func placeWithoutOutbox(t *testing.T, db *pgxpool.Pool, user string, o domain.Order) string {
	t.Helper()
	ctx := context.Background()
	asset, amount := o.Reservation()
	if _, err := db.Exec(ctx, `UPDATE wallets SET available = available - $3, locked = locked + $3 WHERE user_id = $1 AND asset = $2`, user, asset, amount); err != nil {
		t.Fatal(err)
	}
	var id string
	err := db.QueryRow(ctx, `INSERT INTO orders (user_id, client_order_id, symbol, side, price, qty) VALUES ($1, $2, $3, $4, $5, $6) RETURNING id::text`,
		user, uuid.NewString(), o.Symbol, o.Side, o.Price, o.Qty).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// Uma negociação impossível de liquidar (aqui: a compra não tem reserva)
// vai para a DLQ em vez de travar a partição.
func TestPoisonTradeGoesToDeadLetter(t *testing.T) {
	store, db := testStore(t)
	ctx := context.Background()
	buyer := newUser(t, db, map[string]int64{"BRL": 0})
	seller := newUser(t, db, map[string]int64{"SOL": 10})
	var buy string
	db.QueryRow(ctx, `INSERT INTO orders (user_id, client_order_id, symbol, side, price, qty) VALUES ($1, 'x', 'SOL', 'BUY', 100, 1) RETURNING id::text`, buyer).Scan(&buy)
	sell := placeWithoutOutbox(t, db, seller, domain.Order{Symbol: "SOL", Side: domain.Sell, Price: 100, Qty: 1})

	tr := domain.Trade{ID: "test-" + uuid.NewString(), Symbol: "SOL", Seq: time.Now().UnixNano(), Price: 100, Qty: 1,
		BuyOrderID: buy, SellOrderID: sell, BuyerID: buyer, SellerID: seller, ExecutedAt: time.Now().UnixMilli()}
	_, err := store.Settle(ctx, tr)
	if !permanent(err) {
		t.Fatalf("esperava erro permanente, veio %v", err)
	}
	if err := store.DeadLetter(ctx, []byte(`{}`), tr.ID, err); err != nil {
		t.Fatal(err)
	}
	var n int
	db.QueryRow(ctx, `SELECT count(*) FROM settlement_dlq WHERE trade_id = $1`, tr.ID).Scan(&n)
	if n != 1 {
		t.Fatal("negociação não está na DLQ")
	}
	if a, l := balance(t, db, seller, "SOL"); a != 9 || l != 1 {
		t.Fatalf("liquidação parcial vazou: available=%d locked=%d", a, l)
	}
}

// Um lote com negociações repetidas (dentro do lote e entre lotes) tem o
// mesmo efeito que aplicar cada negociação distinta uma vez.
func TestSettleBatchCountsEachTradeOnce(t *testing.T) {
	store, db := testStore(t)
	ctx := context.Background()
	buyer := newUser(t, db, map[string]int64{"BRL": 100_000})
	seller := newUser(t, db, map[string]int64{"ETH": 100})
	buy := placeWithoutOutbox(t, db, buyer, domain.Order{Symbol: "ETH", Side: domain.Buy, Price: 1000, Qty: 30})
	sell := placeWithoutOutbox(t, db, seller, domain.Order{Symbol: "ETH", Side: domain.Sell, Price: 900, Qty: 30})

	base := time.Now().UnixNano()
	mk := func(i int64) domain.Trade {
		return domain.Trade{ID: fmt.Sprintf("test-%d-%d", base, i), Symbol: "ETH", Seq: base + i, Price: 900, Qty: 10,
			BuyOrderID: buy, SellOrderID: sell, BuyerID: buyer, SellerID: seller, ExecutedAt: time.Now().UnixMilli()}
	}
	n, err := store.SettleBatch(ctx, []domain.Trade{mk(1), mk(2), mk(1)})
	if err != nil || n != 2 {
		t.Fatalf("primeiro lote: n=%d err=%v", n, err)
	}
	n, err = store.SettleBatch(ctx, []domain.Trade{mk(2), mk(3)})
	if err != nil || n != 1 {
		t.Fatalf("segundo lote: n=%d err=%v", n, err)
	}
	// 3 negociações de 10 a R$ 9,00 com limite de R$ 10,00.
	if a, l := balance(t, db, buyer, "BRL"); a != 100_000-30_000+3_000 || l != 0 {
		t.Errorf("comprador BRL: available=%d locked=%d", a, l)
	}
	if a, l := balance(t, db, seller, "ETH"); a != 70 || l != 0 {
		t.Errorf("vendedor ETH: available=%d locked=%d", a, l)
	}
	if b, _ := store.Get(ctx, buyer, buy); b.Status != "FILLED" || b.FilledQty != 30 {
		t.Errorf("compra: %s %d", b.Status, b.FilledQty)
	}
}
