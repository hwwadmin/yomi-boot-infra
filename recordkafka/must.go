// Package recordkafka Fail Fast 消费端点
//
// @author zwei
package recordkafka

import (
	"context"

	kafkaapi "github.com/hwwadmin/yomi-boot-infra/kafka/contract"

	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	"github.com/hwwadmin/yomi-boot/logger"
)

// MustStartKafkaRecordConsumer 启动 HTTP 访问记录 Kafka 消费者，失败时 log + panic
func MustStartKafkaRecordConsumer(
	parentCtx context.Context,
	consumer kafkaapi.ConsumerStarter,
	id string,
	cfg KafkaRecordConsumerConfig,
	handler accesslog.Handler,
) {
	if err := StartKafkaRecordConsumer(parentCtx, consumer, id, cfg, handler); err != nil {
		logger.ErrorWithoutCtx("HTTP 访问记录 Kafka 消费者启动失败", "error", err)
		panic(err)
	}
}
