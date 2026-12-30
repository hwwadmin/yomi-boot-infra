package standard

import (
	"context"
	"errors"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	"github.com/hwwadmin/yomi-boot-infra/eventkafka"
	broker "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
)

// 仅实现普通 Kafka 发送接口，不能声称已经收到 broker 确认。
type plainSender struct {
	broker.Sender
	calls int
	key   string
}

func (p *plainSender) PublishJSON(_ context.Context, _, key string, _ any) error {
	p.calls++
	p.key = key
	return nil
}

type confirmingSender struct{ *plainSender }

func (confirmingSender) WaitsForAck() bool { return true }

func TestKafkaAdapterDemandAndAcknowledgement(t *testing.T) {
	sender := new(plainSender)
	evt := wire.Event{Topic: "orders", EventID: "id"}
	plain := eventkafka.Transport{Sender: sender}
	if err := wire.SendConfirmed(t.Context(), plain, evt); !errors.Is(err, wire.ErrAckRequired) || sender.calls != 0 {
		t.Fatal(err, sender.calls)
	}
	if err := plain.Send(t.Context(), evt); err != nil || sender.calls != 1 {
		t.Fatal(err, sender.calls)
	}
	ack := eventkafka.Transport{Sender: confirmingSender{sender}}
	if err := wire.SendConfirmed(t.Context(), ack, evt); err != nil || sender.calls != 2 || sender.key != "id" {
		t.Fatal(err, sender.calls, sender.key)
	}
}
