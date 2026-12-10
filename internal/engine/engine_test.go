package engine

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/equipe-sd/exchange/internal/domain"
)

type record struct {
	offset, ts int64
	order      domain.Order
}

// randomLog gera um log de ordens que se cruzam em torno de um preço central,
// com alguns IDs repetidos (como o relay at-least-once faria).
func randomLog(seed uint64, n int) []record {
	r := rand.New(rand.NewPCG(seed, seed))
	symbols := []string{"BTC", "ETH", "SOL"}
	var log []record
	for i := range n {
		id := fmt.Sprintf("o%d", i)
		if i > 0 && r.IntN(20) == 0 {
			id = log[r.IntN(len(log))].order.ID // duplicata
		}
		side := domain.Buy
		if r.IntN(2) == 0 {
			side = domain.Sell
		}
		log = append(log, record{offset: int64(i), ts: int64(1000 + i), order: domain.Order{
			ID: id, UserID: fmt.Sprintf("u%d", r.IntN(5)), Symbol: symbols[r.IntN(len(symbols))],
			Side: side, Price: int64(95 + r.IntN(11)), Qty: int64(1 + r.IntN(10)),
		}})
	}
	return log
}

func run(p *Partition, log []record) (published []domain.Trade, results map[Result]int) {
	results = map[Result]int{}
	for _, rec := range log {
		trades, res := p.Apply(rec.offset, rec.ts, rec.order)
		results[res]++
		if res == Live {
			published = append(published, trades...)
		}
	}
	return published, results
}

func TestReplayProducesIdenticalTrades(t *testing.T) {
	log := randomLog(1, 2000)
	a, _ := run(NewPartition(3, 0), log)
	b, _ := run(NewPartition(3, 0), log)
	if len(a) == 0 {
		t.Fatal("o log de teste não gerou negociações")
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatal("o mesmo log gerou negociações diferentes")
	}
}

// O dono antigo processa até o offset 1200 e "cai". A nova dona reprocessa
// tudo em silêncio até 1200 e publica o resto. A união do que os dois
// publicaram tem que ser igual ao que um único motor publicaria sem falha.
func TestFailoverContinuesWhereOldOwnerStopped(t *testing.T) {
	log := randomLog(2, 2000)
	const cut = 1200

	want, _ := run(NewPartition(0, 0), log)
	before, _ := run(NewPartition(0, 0), log[:cut])
	after, results := run(NewPartition(0, cut), log)

	if results[Replay] == 0 || results[Live] == 0 {
		t.Fatalf("esperava replay e processamento normal, veio %v", results)
	}
	got := append(before, after...)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("failover divergiu: %d negociações, esperado %d", len(got), len(want))
	}
}

// Se o dono antigo publicou mas caiu antes de confirmar o offset, a nova dona
// republica as mesmas negociações, com os mesmos IDs e seq. É isso que deixa
// os consumidores descartarem a duplicata.
func TestRepublishAfterCrashUsesSameIDs(t *testing.T) {
	log := randomLog(3, 500)
	published, _ := run(NewPartition(1, 0), log[:300])
	committed := int64(250) // publicou até 300, confirmou só até 250
	again, _ := run(NewPartition(1, committed), log[:300])

	byID := map[string]domain.Trade{}
	for _, tr := range published {
		byID[tr.ID] = tr
	}
	for _, tr := range again {
		if orig, ok := byID[tr.ID]; !ok || orig != tr {
			t.Fatalf("negociação republicada %s difere da original", tr.ID)
		}
	}
}

func TestSeqHasNoGapsPerSymbol(t *testing.T) {
	trades, _ := run(NewPartition(0, 0), randomLog(4, 3000))
	last := map[string]int64{}
	for _, tr := range trades {
		if tr.Seq != last[tr.Symbol]+1 {
			t.Fatalf("%s: seq %d depois de %d", tr.Symbol, tr.Seq, last[tr.Symbol])
		}
		last[tr.Symbol] = tr.Seq
	}
}

func TestDuplicateOrderIsIgnored(t *testing.T) {
	p := NewPartition(0, 0)
	sell := domain.Order{ID: "s1", UserID: "a", Symbol: "BTC", Side: domain.Sell, Price: 100, Qty: 5}
	buy := domain.Order{ID: "b1", UserID: "b", Symbol: "BTC", Side: domain.Buy, Price: 100, Qty: 5}

	p.Apply(0, 1, sell)
	if _, res := p.Apply(1, 2, sell); res != Duplicate {
		t.Fatalf("segunda cópia da venda: %v", res)
	}
	trades, _ := p.Apply(2, 3, buy)
	if len(trades) != 1 || trades[0].Qty != 5 {
		t.Fatalf("a duplicata entrou no livro: %+v", trades)
	}
	if trades[0].ID != "p0-o2-0" || trades[0].ExecutedAt != 3 {
		t.Fatalf("ID ou timestamp não determinístico: %+v", trades[0])
	}
}

func TestInvalidOrderIsSkipped(t *testing.T) {
	p := NewPartition(0, 0)
	if _, res := p.Apply(0, 1, domain.Order{ID: "x", Symbol: "btc", Side: domain.Buy, Price: 1, Qty: 1}); res != Invalid {
		t.Fatalf("ordem inválida: %v", res)
	}
}
