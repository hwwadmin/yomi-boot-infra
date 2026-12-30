// Package recordstream 提供 HTTP 访问记录采集与处理能力
//
// @author zwei
package recordstream

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/recordwire"
	streamapi "github.com/hwwadmin/yomi-boot-infra/redisstream/contract"
	"github.com/hwwadmin/yomi-boot/errs"
	"github.com/hwwadmin/yomi-boot/logger"
)

// RedisStreamConsumerID 是 HTTP 访问记录 Redis Stream 消费者在 ConsumerManager 中的标识
const RedisStreamConsumerID = "httprecord"

// RedisStreamRecordConsumerConfig 表示 HTTP 访问记录 Redis Stream 消费者参数
type RedisStreamRecordConsumerConfig struct {
	Start    string // 仅新建组生效，默认 "0"，可显式指定 "$"。
	Stream   string // Stream 是逻辑 stream 名
	Group    string // Group 是消费组标识
	Consumer string // Consumer 是本实例消费者名（同组内须唯一）
}

// StartRedisStreamRecordConsumer 启动 HTTP 访问记录 Redis Stream 消费者
func StartRedisStreamRecordConsumer(
	parentCtx context.Context,
	consumer streamapi.ConsumerStarter,
	id string,
	cfg RedisStreamRecordConsumerConfig,
	handler accesslog.Handler,
) error {
	if consumer == nil {
		return errs.New("redis stream 消费者未初始化")
	}
	if handler == nil {
		return errs.New("HTTP 访问记录消费处理函数不能为空")
	}
	if strings.TrimSpace(cfg.Stream) == "" {
		return errs.New("HTTP 访问记录消费 stream 不能为空")
	}
	if strings.TrimSpace(cfg.Group) == "" {
		return errs.New("HTTP 访问记录消费组不能为空")
	}
	if strings.TrimSpace(cfg.Consumer) == "" {
		return errs.New("HTTP 访问记录消费者名不能为空")
	}

	start, err := StreamStart(cfg.Start)
	if err != nil {
		return err
	}
	return consumer.Start(parentCtx, id, streamapi.GroupConfig{
		Start:    start,
		Stream:   cfg.Stream,
		Group:    cfg.Group,
		Consumer: cfg.Consumer,
	}, RedisStreamHandler(handler))
}

// RedisStreamHandler 复用消息解码和结果映射。
func RedisStreamHandler(handler accesslog.Handler) streamapi.Handler {
	return func(ctx context.Context, entry streamapi.Entry) streamapi.HandleResult {
		payload := entry.Payload()
		if len(payload) == 0 {
			logger.Warn(ctx, "HTTP 访问记录 Redis Stream 消息无 payload，已丢弃",
				"stream", entry.Stream,
				"id", entry.ID,
			)
			return streamapi.HandleDead
		}

		var wire recordwire.Record
		if err := json.Unmarshal(payload, &wire); err != nil {
			logger.Warn(ctx, "HTTP 访问记录 Redis Stream 消息反序列化失败，已丢弃",
				"error", err,
				"stream", entry.Stream,
				"id", entry.ID,
			)
			return streamapi.HandleDead
		}

		record := recordwire.ToRecord(wire)
		if record == nil {
			logger.Warn(ctx, "HTTP 访问记录 Redis Stream 消息内容无效，已丢弃",
				"stream", entry.Stream,
				"id", entry.ID,
			)
			return streamapi.HandleDead
		}

		return mapRecordHandlerResultToRedisStream(handler(ctx, record))
	}
}

// mapRecordHandlerResultToRedisStream 将共用 accesslog.Result 映射为 Redis Stream HandleResult
func mapRecordHandlerResultToRedisStream(result accesslog.Result) streamapi.HandleResult {
	switch result.Status {
	case accesslog.OK:
		return streamapi.HandleAck
	case accesslog.Retry:
		return streamapi.HandleRetry
	case accesslog.Drop:
		return streamapi.HandleDead
	default:
		return streamapi.HandleDead
	}
}

// StreamStart 规范化 Redis Stream 新消费组的起始位置。
func StreamStart(start string) (string, error) {
	switch strings.TrimSpace(start) {
	case "", "0":
		return "0", nil
	case "$":
		return "$", nil
	default:
		return "", errs.New("http_record.backend.stream_start 仅支持 0 或 $")
	}
}
