// Package kafkax concentra a configuração do cliente Kafka (franz-go) usada
// pelos serviços.
package kafkax

import (
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/equipe-sd/exchange/internal/platform"
)

// Producer cria um cliente só de produção. A chave da mensagem é o código do
// ativo, e o particionador padrão (murmur2) manda o mesmo ativo sempre para a
// mesma partição (ADR-001).
func Producer(opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{
		kgo.SeedBrokers(platform.Brokers()...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(2 * time.Millisecond),
	}
	return kgo.NewClient(append(base, opts...)...)
}

// GroupConsumer cria um consumidor de grupo com commit manual. Com
// BlockRebalanceOnPoll, uma partição nunca troca de dono no meio do
// processamento de um lote: o rebalance espera o AllowRebalance.
//
// Sessão de 6 s: é o tempo que o grupo leva para perceber que uma instância
// morreu sem avisar (kill -9). Ele domina o tempo de failover do motor.
func GroupConsumer(group, topic string, opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{
		kgo.SeedBrokers(platform.Brokers()...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.SessionTimeout(6 * time.Second),
		kgo.HeartbeatInterval(time.Second),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(100 * time.Millisecond),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(time.Millisecond),
	}
	return kgo.NewClient(append(base, opts...)...)
}
