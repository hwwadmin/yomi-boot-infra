package eventkafka

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	kafkaapi "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
)

// Transport 借用 Kafka 发送端。事件 ID 是分区键，生命周期由发送端所有者管理。
type Transport struct{ Sender kafkaapi.Sender }

func (t Transport) WaitsForAck() bool { return kafkaapi.RequireBrokerAck(t.Sender) == nil }

func (t Transport) Send(ctx context.Context, evt wire.Event) error {
	return t.Sender.PublishJSON(ctx, evt.Topic, evt.EventID, evt)
}
