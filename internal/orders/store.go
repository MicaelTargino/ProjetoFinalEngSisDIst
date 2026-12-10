// Package orders é o núcleo do order-service: reserva de saldo ACID,
// Transactional Outbox e liquidação idempotente das negociações (ADR-003).
package orders

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/equipe-sd/exchange/internal/domain"
)

var (
	ErrInsufficientFunds = errors.New("saldo insuficiente")
	ErrNotFound          = errors.New("ordem não encontrada")
)

type Store struct{ db *pgxpool.Pool }

func NewStore(db *pgxpool.Pool) *Store { return &Store{db: db} }

// OrderView é o que a API devolve.
type OrderView struct {
	ID            string    `json:"id"`
	ClientOrderID string    `json:"client_order_id"`
	Symbol        string    `json:"symbol"`
	Side          string    `json:"side"`
	Price         int64     `json:"price"`
	Qty           int64     `json:"qty"`
	FilledQty     int64     `json:"filled_qty"`
	Status        string    `json:"status"`
	CreatedAt     time.Time `json:"created_at"`
}

// Place grava a ordem, reserva o saldo e grava o evento no outbox numa única
// transação. Se a chave de idempotência já existe, devolve a ordem original
// com created=false, sem reservar de novo.
func (s *Store) Place(ctx context.Context, userID, clientOrderID string, o domain.Order) (OrderView, bool, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return OrderView{}, false, err
	}
	defer tx.Rollback(ctx)

	var v OrderView
	err = tx.QueryRow(ctx, `
		INSERT INTO orders (user_id, client_order_id, symbol, side, price, qty)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (user_id, client_order_id) DO NOTHING
		RETURNING id::text, created_at`,
		userID, clientOrderID, o.Symbol, o.Side, o.Price, o.Qty).Scan(&v.ID, &v.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		// Requisição repetida: a transação concorrente que inseriu já terminou.
		existing, err := s.getByClientID(ctx, tx, userID, clientOrderID)
		return existing, false, err
	}
	if err != nil {
		return OrderView{}, false, err
	}

	// Reserva atômica: a condição available >= x faz a checagem e a escrita
	// num passo só, sem SELECT ... FOR UPDATE.
	asset, amount := o.Reservation()
	tag, err := tx.Exec(ctx, `
		UPDATE wallets SET available = available - $3, locked = locked + $3
		WHERE user_id = $1 AND asset = $2 AND available >= $3`, userID, asset, amount)
	if err != nil {
		return OrderView{}, false, err
	}
	if tag.RowsAffected() == 0 {
		return OrderView{}, false, ErrInsufficientFunds
	}

	o.ID, o.UserID, o.CreatedAt = v.ID, userID, v.CreatedAt.UnixMilli()
	payload, _ := json.Marshal(o)
	if _, err := tx.Exec(ctx, `INSERT INTO outbox (topic, key, payload) VALUES ($1, $2, $3)`,
		domain.TopicOrders, o.Symbol, payload); err != nil {
		return OrderView{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return OrderView{}, false, err
	}
	v.ClientOrderID, v.Symbol, v.Side, v.Price, v.Qty, v.Status = clientOrderID, o.Symbol, string(o.Side), o.Price, o.Qty, "NEW"
	return v, true, nil
}

const orderCols = `id::text, client_order_id, symbol, side, price, qty, filled_qty, status, created_at`

func scanOrder(row pgx.Row) (OrderView, error) {
	var v OrderView
	err := row.Scan(&v.ID, &v.ClientOrderID, &v.Symbol, &v.Side, &v.Price, &v.Qty, &v.FilledQty, &v.Status, &v.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, ErrNotFound
	}
	return v, err
}

func (s *Store) getByClientID(ctx context.Context, q pgx.Tx, userID, clientOrderID string) (OrderView, error) {
	return scanOrder(q.QueryRow(ctx, `SELECT `+orderCols+` FROM orders WHERE user_id = $1 AND client_order_id = $2`, userID, clientOrderID))
}

// Get devolve a ordem só se ela pertencer ao usuário.
func (s *Store) Get(ctx context.Context, userID, id string) (OrderView, error) {
	return scanOrder(s.db.QueryRow(ctx, `SELECT `+orderCols+` FROM orders WHERE id::text = $1 AND user_id = $2`, id, userID))
}

type Balance struct {
	Asset     string `json:"asset"`
	Available int64  `json:"available"`
	Locked    int64  `json:"locked"`
}

func (s *Store) Wallet(ctx context.Context, userID string) ([]Balance, error) {
	rows, err := s.db.Query(ctx, `SELECT asset, available, locked FROM wallets WHERE user_id = $1 ORDER BY asset`, userID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Balance, error) {
		var b Balance
		return b, r.Scan(&b.Asset, &b.Available, &b.Locked)
	})
}

func (s *Store) UserExists(ctx context.Context, userID string) (bool, error) {
	var ok bool
	err := s.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM users WHERE id = $1)`, userID).Scan(&ok)
	return ok, err
}

// OutboxBacklog conta os eventos ainda não publicados no Kafka.
func (s *Store) OutboxBacklog(ctx context.Context) (int64, error) {
	var n int64
	err := s.db.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&n)
	return n, err
}

type walletKey struct{ user, asset string }
type walletDelta struct{ available, locked int64 }

// Settle liquida uma única negociação. Devolve applied=false se ela já
// tinha sido liquidada.
func (s *Store) Settle(ctx context.Context, t domain.Trade) (applied bool, err error) {
	n, err := s.SettleBatch(ctx, []domain.Trade{t})
	return n == 1, err
}

// SettleBatch aplica um lote de negociações às carteiras e às ordens numa
// única transação (um fsync por lote, e não por negociação). É idempotente: a
// chave primária de settled_trades faz uma negociação repetida não mudar nada.
// Devolve quantas negociações do lote eram novas.
//
// Os efeitos de todas as negociações são somados por carteira e por ordem e
// gravados numa ordem fixa (usuário, ativo). Como as somas comutam, o
// resultado é o mesmo da aplicação uma a uma, e duas réplicas liquidando ao
// mesmo tempo travam as linhas sempre na mesma ordem: sem deadlock.
func (s *Store) SettleBatch(ctx context.Context, trades []domain.Trade) (int, error) {
	if len(trades) == 0 {
		return 0, nil
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	cols := struct {
		id, symbol, buyer, seller []string
		seq, price, qty           []int64
		at                        []time.Time
	}{}
	for _, t := range trades {
		cols.id, cols.symbol = append(cols.id, t.ID), append(cols.symbol, t.Symbol)
		cols.buyer, cols.seller = append(cols.buyer, t.BuyerID), append(cols.seller, t.SellerID)
		cols.seq, cols.price, cols.qty = append(cols.seq, t.Seq), append(cols.price, t.Price), append(cols.qty, t.Qty)
		cols.at = append(cols.at, time.UnixMilli(t.ExecutedAt))
	}
	rows, err := tx.Query(ctx, `
		INSERT INTO settled_trades (trade_id, symbol, seq, price, qty, buyer_id, seller_id, executed_at)
		SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::bigint[], $6::text[], $7::text[], $8::timestamptz[])
		ON CONFLICT DO NOTHING
		RETURNING trade_id`,
		cols.id, cols.symbol, cols.seq, cols.price, cols.qty, cols.buyer, cols.seller, cols.at)
	if err != nil {
		return 0, err
	}
	fresh, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	if len(fresh) == 0 {
		return 0, nil
	}
	isFresh := make(map[string]bool, len(fresh))
	for _, id := range fresh {
		isFresh[id] = true
	}

	// O comprador reservou ao preço limite dele; a negociação sai ao preço do
	// maker, que pode ser menor. A diferença volta para o saldo disponível.
	var buyIDs []string
	for _, t := range trades {
		if isFresh[t.ID] {
			buyIDs = append(buyIDs, t.BuyOrderID)
		}
	}
	limits := map[string]int64{}
	rows, err = tx.Query(ctx, `SELECT id::text, price FROM orders WHERE id::text = ANY($1)`, buyIDs)
	if err != nil {
		return 0, err
	}
	for rows.Next() {
		var id string
		var price int64
		if err := rows.Scan(&id, &price); err != nil {
			return 0, err
		}
		limits[id] = price
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}

	wallets := map[walletKey]walletDelta{}
	add := func(user, asset string, avail, locked int64) {
		d := wallets[walletKey{user, asset}]
		d.available += avail
		d.locked += locked
		wallets[walletKey{user, asset}] = d
	}
	fills := map[string]int64{}
	for _, t := range trades {
		if !isFresh[t.ID] {
			continue
		}
		isFresh[t.ID] = false // a mesma negociação repetida dentro do lote conta uma vez
		limit, ok := limits[t.BuyOrderID]
		if !ok {
			return 0, fmt.Errorf("ordem de compra %s não existe: %w", t.BuyOrderID, ErrNotFound)
		}
		add(t.BuyerID, domain.QuoteAsset, (limit-t.Price)*t.Qty, -limit*t.Qty)
		add(t.BuyerID, t.Symbol, t.Qty, 0)
		add(t.SellerID, t.Symbol, 0, -t.Qty)
		add(t.SellerID, domain.QuoteAsset, t.Price*t.Qty, 0)
		fills[t.BuyOrderID] += t.Qty
		fills[t.SellOrderID] += t.Qty
	}

	keys := make([]walletKey, 0, len(wallets))
	for k := range wallets {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].user != keys[j].user {
			return keys[i].user < keys[j].user
		}
		return keys[i].asset < keys[j].asset
	})
	for _, k := range keys {
		d := wallets[k]
		// Crédito puro pode criar a carteira (primeira compra do ativo). Débito
		// só atualiza: o CHECK do Postgres vale também para a linha proposta
		// de um INSERT ... ON CONFLICT, então ela não pode ser negativa.
		query := `UPDATE wallets SET available = available + $3, locked = locked + $4 WHERE user_id = $1 AND asset = $2`
		if d.available >= 0 && d.locked >= 0 {
			query = `INSERT INTO wallets (user_id, asset, available, locked) VALUES ($1, $2, $3, $4)
				ON CONFLICT (user_id, asset) DO UPDATE
				SET available = wallets.available + EXCLUDED.available, locked = wallets.locked + EXCLUDED.locked`
		}
		tag, err := tx.Exec(ctx, query, k.user, k.asset, d.available, d.locked)
		if err != nil {
			return 0, fmt.Errorf("carteira %s/%s: %w", k.user, k.asset, err)
		}
		if tag.RowsAffected() == 0 {
			return 0, fmt.Errorf("carteira %s/%s não existe", k.user, k.asset)
		}
	}

	ids := make([]string, 0, len(fills))
	for id := range fills {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if _, err := tx.Exec(ctx, `
			UPDATE orders SET filled_qty = filled_qty + $2,
				status = CASE WHEN filled_qty + $2 = qty THEN 'FILLED' ELSE 'PARTIALLY_FILLED' END
			WHERE id::text = $1`, id, fills[id]); err != nil {
			return 0, err
		}
	}
	return len(fresh), tx.Commit(ctx)
}

// DeadLetter guarda uma negociação que não pôde ser liquidada.
func (s *Store) DeadLetter(ctx context.Context, payload []byte, tradeID string, cause error) error {
	_, err := s.db.Exec(ctx, `INSERT INTO settlement_dlq (trade_id, payload, error) VALUES ($1, $2, $3)
		ON CONFLICT (trade_id) DO NOTHING`, tradeID, payload, cause.Error())
	return err
}
