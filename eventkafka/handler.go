// Package eventkafka 将 Kafka 位点和确认规则与事件收件分离。
package eventkafka

import (
	"context"
	"strconv"

	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	kafkaapi "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	"github.com/hwwadmin/yomi-boot/logger"
)

// Delivery 为不同分区的相同偏移量生成独立的重试标识。
func Delivery(msg kafkaapi.Message) wire.Delivery {
	return wire.Delivery{Topic: msg.Topic, Value: msg.Value, Position: "kafka:" + strconv.Itoa(msg.Partition) + ":" + strconv.FormatInt(msg.Offset, 10)}
}

// Wrap 将收件箱的重试决定传给 Kafka，防止通用重试上限提前提交消息。
func Wrap(receiver wire.Receiver, handler wire.Handler) kafkaapi.ConsumeHandler {
	return func(ctx context.Context, msg kafkaapi.Message) (result kafkaapi.ConsumeResult) {
		defer func() {
			if cause := recover(); cause != nil {
				result = kafkaapi.ConsumeRetryManaged
				logger.Error(ctx, "事件接收器异常，保留重试", "topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "panic", cause)
			}
		}()
		switch receiver.Receive(ctx, Delivery(msg), handler) {
		case wire.Ack:
			return kafkaapi.ConsumeOK
		case wire.Drop:
			return kafkaapi.ConsumeDrop
		default:
			return kafkaapi.ConsumeRetryManaged
		}
	}
}
