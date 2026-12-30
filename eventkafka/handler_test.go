package eventkafka

import (
	"context"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	kafkaapi "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
)

type receiverFunc func(context.Context, wire.Delivery, wire.Handler) wire.Outcome

func (f receiverFunc) Receive(ctx context.Context, msg wire.Delivery, h wire.Handler) wire.Outcome {
	return f(ctx, msg, h)
}

func TestWrapPreservesDeliveryAndCommitDecision(t *testing.T) {
	msg := kafkaapi.Message{Topic: "orders", Partition: 3, Offset: 1 << 40, Value: []byte("body")}
	for _, tc := range []struct {
		name    string
		outcome wire.Outcome
		want    kafkaapi.ConsumeResult
	}{
		{"persisted", wire.Ack, kafkaapi.ConsumeOK},
		{"invalid", wire.Drop, kafkaapi.ConsumeDrop},
		{"retry", wire.Retry, kafkaapi.ConsumeRetryManaged},
		{"unknown", wire.Outcome(99), kafkaapi.ConsumeRetryManaged},
		{"panic", wire.Retry, kafkaapi.ConsumeRetryManaged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recv := receiverFunc(func(ctx context.Context, d wire.Delivery, h wire.Handler) wire.Outcome {
				if ctx != t.Context() || d.Topic != msg.Topic || d.Position != "kafka:3:1099511627776" || string(d.Value) != "body" || h == nil {
					t.Fatal(d)
				}
				if tc.name == "panic" {
					panic("receiver failed")
				}
				return tc.outcome
			})
			handle := Wrap(recv, func(context.Context, wire.Event) error { return nil })
			if got := handle(t.Context(), msg); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}
