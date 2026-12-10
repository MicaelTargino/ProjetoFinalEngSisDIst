//go:build integration

// Testes com Redis real:
//
//	TEST_REDIS_ADDR=localhost:6379 go test -tags integration ./internal/quotes
package quotes

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/equipe-sd/exchange/internal/domain"
)

func testRedis(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR não definido")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { rdb.Close() })
	return rdb
}

func TestApplyScriptIsMonotonicAndPublishes(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	symbol := fmt.Sprintf("T%d", time.Now().UnixNano()%1e8)
	t.Cleanup(func() { rdb.Del(ctx, key(symbol)); rdb.SRem(ctx, symbolsKey, symbol) })

	sub := rdb.Subscribe(ctx, Channel)
	defer sub.Close()
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	msgs := sub.Channel()

	trade := func(seq, price int64) domain.Trade {
		return domain.Trade{ID: fmt.Sprintf("t%d", seq), Symbol: symbol, Seq: seq, Price: price, Qty: 2, ExecutedAt: 1000 + seq}
	}
	steps := []struct {
		t    domain.Trade
		want bool
	}{
		{trade(1, 100), true},
		{trade(3, 300), true},
		{trade(2, 200), false}, // fora de ordem
		{trade(3, 300), false}, // duplicata
		{trade(4, 400), true},
	}
	for i, s := range steps {
		ok, err := Apply(ctx, rdb, s.t)
		if err != nil || ok != s.want {
			t.Fatalf("passo %d: applied=%v err=%v", i, ok, err)
		}
	}

	q, _, err := Get(ctx, rdb, symbol)
	if err != nil || q.Price != 400 || q.Seq != 4 || q.Volume != 6 {
		t.Fatalf("cotação final %+v err=%v", q, err)
	}

	var published []int64
	timeout := time.After(2 * time.Second)
	for len(published) < 3 {
		select {
		case m := <-msgs:
			pq, err := decode(m.Payload)
			if err == nil && pq.Symbol == symbol {
				published = append(published, pq.Seq)
			}
		case <-timeout:
			t.Fatalf("publicações recebidas: %v", published)
		}
	}
	if fmt.Sprint(published) != "[1 3 4]" {
		t.Fatalf("publicou %v, esperado [1 3 4]", published)
	}
}

// Duas "réplicas" aplicando as mesmas 500 negociações, em paralelo: a
// visão termina no maior seq e cada negociação é contada uma vez no volume.
func TestConcurrentApplyKeepsHighestSeq(t *testing.T) {
	rdb := testRedis(t)
	ctx := context.Background()
	symbol := fmt.Sprintf("C%d", time.Now().UnixNano()%1e8)
	t.Cleanup(func() { rdb.Del(ctx, key(symbol)); rdb.SRem(ctx, symbolsKey, symbol) })

	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seq := int64(1); seq <= 500; seq++ {
				Apply(ctx, rdb, domain.Trade{ID: fmt.Sprint(seq), Symbol: symbol, Seq: seq, Price: seq, Qty: 1})
			}
		}()
	}
	wg.Wait()
	q, _, _ := Get(ctx, rdb, symbol)
	if q.Seq != 500 || q.Price != 500 || q.Volume != 500 {
		t.Fatalf("visão final %+v", q)
	}
}
