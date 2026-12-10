package quotes

import (
	"testing"
)

func TestCacheIgnoresStaleAndDuplicateQuotes(t *testing.T) {
	c := NewCache()
	if !c.Put(Quote{Symbol: "BTC", Seq: 5, Price: 100}) {
		t.Fatal("primeira cotação recusada")
	}
	if c.Put(Quote{Symbol: "BTC", Seq: 5, Price: 999}) {
		t.Fatal("duplicata aceita")
	}
	if c.Put(Quote{Symbol: "BTC", Seq: 3, Price: 50}) {
		t.Fatal("cotação antiga aceita")
	}
	if !c.Put(Quote{Symbol: "BTC", Seq: 6, Price: 101}) {
		t.Fatal("cotação nova recusada")
	}
	if q, _ := c.Get("BTC"); q.Price != 101 {
		t.Fatalf("preço %d, esperado 101", q.Price)
	}
}

func TestHubDropsSlowClientWithoutBlocking(t *testing.T) {
	h := NewHub()
	slow := &client{symbols: map[string]bool{}, send: make(chan Quote, 2)}
	fast := &client{symbols: map[string]bool{"ETH": true}, send: make(chan Quote, 64)}
	h.add(slow)
	h.add(fast)

	for i := range 5 {
		h.Broadcast(Quote{Symbol: "BTC", Seq: int64(i + 1)})
	}
	h.Broadcast(Quote{Symbol: "ETH", Seq: 1})

	if _, ok := h.clients[slow]; ok {
		t.Fatal("cliente lento continua conectado")
	}
	if len(fast.send) != 1 {
		t.Fatalf("cliente filtrado por ETH recebeu %d mensagens", len(fast.send))
	}
}
