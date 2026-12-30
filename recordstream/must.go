// Package recordstream Fail Fast 消费端点
//
// @author zwei
package recordstream

import (
	"context"

	streamapi "github.com/hwwadmin/yomi-boot-infra/redisstream/contract"

	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	"github.com/hwwadmin/yomi-boot/logger"
)

// MustStartRedisStreamRecordConsumer 启动 HTTP 访问记录 Redis Stream 消费者，失败时 log + panic
func MustStartRedisStreamRecordConsumer(
	parentCtx context.Context,
	consumer streamapi.ConsumerStarter,
	id string,
	cfg RedisStreamRecordConsumerConfig,
	handler accesslog.Handler,
) {
	if err := StartRedisStreamRecordConsumer(parentCtx, consumer, id, cfg, handler); err != nil {
		logger.ErrorWithoutCtx("HTTP 访问记录 Redis Stream 消费者启动失败", "error", err)
		panic(err)
	}
}
