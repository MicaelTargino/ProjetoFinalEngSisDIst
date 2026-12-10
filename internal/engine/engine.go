// Package engine é o núcleo determinístico do matching-engine (ADR-001 e ADR-004).
//
// Um Partition guarda os livros de todos os ativos de uma partição do tópico
// "orders". Ele não sabe nada de Kafka: recebe (offset, timestamp, ordem) na
// ordem do log e devolve as negociações. Por isso pode ser testado sem broker,
// e o mesmo log sempre gera as mesmas negociações, com os mesmos IDs.
package engine

import (
	"fmt"

	"github.com/equipe-sd/exchange/internal/domain"
	"github.com/equipe-sd/exchange/internal/orderbook"
)

// Result diz o que aconteceu com uma ordem.
type Result int

const (
	Live      Result = iota // processada e as negociações devem ser publicadas
	Replay                  // processada só para reconstruir o livro (já publicada pelo dono anterior)
	Duplicate               // ID já visto: o relay do outbox é at-least-once
	Invalid                 // não passou na validação do domínio
)

func (r Result) String() string {
	return [...]string{"live", "replay", "duplicate", "invalid"}[r]
}

type Partition struct {
	id          int32
	replayUntil int64 // offset confirmado pelo dono anterior
	books       map[string]*orderbook.Book
	seen        map[string]struct{}
}

// NewPartition cria o estado de uma partição recém-recebida. Ordens com
// offset menor que replayUntil já tiveram as negociações publicadas pelo dono
// anterior e são reprocessadas em silêncio.
func NewPartition(id int32, replayUntil int64) *Partition {
	return &Partition{
		id:          id,
		replayUntil: max(replayUntil, 0),
		books:       make(map[string]*orderbook.Book),
		seen:        make(map[string]struct{}),
	}
}

// ReplayUntil devolve o offset a partir do qual as negociações são publicadas.
func (p *Partition) ReplayUntil() int64 { return p.replayUntil }

// Apply processa a ordem lida no offset informado. ts é o timestamp do
// registro no Kafka (e não o relógio local), para manter o determinismo.
func (p *Partition) Apply(offset, ts int64, o domain.Order) ([]domain.Trade, Result) {
	if o.Validate() != nil || o.ID == "" {
		return nil, Invalid
	}
	if _, dup := p.seen[o.ID]; dup {
		return nil, Duplicate
	}
	p.seen[o.ID] = struct{}{}

	book := p.books[o.Symbol]
	if book == nil {
		book = orderbook.New(o.Symbol)
		p.books[o.Symbol] = book
	}
	trades := book.Submit(o, fmt.Sprintf("p%d-o%d", p.id, offset), ts)
	if offset < p.replayUntil {
		return trades, Replay
	}
	return trades, Live
}

// Book devolve o livro de um ativo (nil se ainda não houve ordens).
func (p *Partition) Book(symbol string) *orderbook.Book { return p.books[symbol] }
