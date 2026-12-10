// Package quotes é o lado de leitura (CQRS) do sistema: mantém a visão
// materializada das cotações no Redis e a distribui para os clientes (ADR-002).
package quotes

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/equipe-sd/exchange/internal/domain"
)

// Channel é o canal Pub/Sub que leva cada cotação nova a todas as réplicas.
const Channel = "quotes"

const symbolsKey = "quotes:symbols"

func key(symbol string) string { return "quote:" + symbol }

// Quote é a visão de leitura de um ativo.
type Quote struct {
	Symbol     string `json:"symbol"`
	Seq        int64  `json:"seq"`
	Price      int64  `json:"price"`
	LastQty    int64  `json:"last_qty"`
	Volume     int64  `json:"volume"`
	TradeID    string `json:"trade_id"`
	ExecutedAt int64  `json:"executed_at"` // ms
}

// applyScript grava a negociação só se o seq for maior que o atual. Como o
// script roda inteiro dentro do Redis, a comparação e a escrita são atômicas:
// duas réplicas aplicando ao mesmo tempo não perdem atualização, e uma
// mensagem repetida ou atrasada não sobrescreve um preço mais novo.
var applyScript = redis.NewScript(`
local cur = tonumber(redis.call('HGET', KEYS[1], 'seq') or '0')
local seq = tonumber(ARGV[2])
if seq <= cur then return 0 end
local vol = redis.call('HINCRBY', KEYS[1], 'volume', ARGV[4])
redis.call('HSET', KEYS[1], 'symbol', ARGV[1], 'seq', ARGV[2], 'price', ARGV[3],
  'last_qty', ARGV[4], 'trade_id', ARGV[5], 'executed_at', ARGV[6])
redis.call('SADD', KEYS[2], ARGV[1])
redis.call('PUBLISH', ARGV[7], cjson.encode({
  symbol = ARGV[1], seq = seq, price = tonumber(ARGV[3]), last_qty = tonumber(ARGV[4]),
  volume = vol, trade_id = ARGV[5], executed_at = tonumber(ARGV[6])}))
return 1
`)

// Apply aplica uma negociação na visão. Devolve false se ela já tinha sido
// aplicada (ou se é mais antiga que a cotação atual).
func Apply(ctx context.Context, rdb redis.Scripter, t domain.Trade) (bool, error) {
	n, err := applyScript.Run(ctx, rdb, []string{key(t.Symbol), symbolsKey},
		t.Symbol, t.Seq, t.Price, t.Qty, t.ID, t.ExecutedAt, Channel).Int()
	return n == 1, err
}

// Get lê a cotação de um ativo no Redis. ok=false se o ativo não existe.
func Get(ctx context.Context, rdb redis.Cmdable, symbol string) (q Quote, ok bool, err error) {
	m, err := rdb.HGetAll(ctx, key(symbol)).Result()
	if err != nil || len(m) == 0 {
		return q, false, err
	}
	n := func(f string) int64 { v, _ := strconv.ParseInt(m[f], 10, 64); return v }
	return Quote{
		Symbol: m["symbol"], Seq: n("seq"), Price: n("price"), LastQty: n("last_qty"),
		Volume: n("volume"), TradeID: m["trade_id"], ExecutedAt: n("executed_at"),
	}, true, nil
}

// Symbols lista os ativos que já tiveram negociação.
func Symbols(ctx context.Context, rdb redis.Cmdable) ([]string, error) {
	return rdb.SMembers(ctx, symbolsKey).Result()
}

// Cache é a cópia local de cada réplica, usada quando o Redis está fora.
// Ele também aplica a regra do seq, para não regredir com mensagens velhas.
type Cache struct {
	mu     sync.RWMutex
	quotes map[string]Quote
}

func NewCache() *Cache { return &Cache{quotes: map[string]Quote{}} }

// Put guarda a cotação se ela for mais nova que a atual.
func (c *Cache) Put(q Quote) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.quotes[q.Symbol]; ok && q.Seq <= cur.Seq {
		return false
	}
	c.quotes[q.Symbol] = q
	return true
}

func (c *Cache) Get(symbol string) (Quote, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	q, ok := c.quotes[symbol]
	return q, ok
}

func (c *Cache) All() []Quote {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]Quote, 0, len(c.quotes))
	for _, q := range c.quotes {
		out = append(out, q)
	}
	return out
}

func decode(payload string) (Quote, error) {
	var q Quote
	err := json.Unmarshal([]byte(payload), &q)
	return q, err
}
