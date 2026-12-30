package kafkaapi

import (
	"context"

	"github.com/hwwadmin/yomi-boot/errs"
	"github.com/hwwadmin/yomi-boot/task"
)

// Sender 只授予 Kafka 消息发送权限。
// 同步调用返回后可以复用请求缓冲区。超时或取消时，在途消息的投递结果仍可能未知。
type Sender interface {
	// Publish 向指定主题发布一条消息。相同内容的消息键进入同一分区；nil 键按轮询分散
	Publish(ctx context.Context, req PublishRequest) error
	// PublishBatch 批量发布多条消息
	PublishBatch(ctx context.Context, reqs []PublishRequest) error
	// PublishJSON 将对象序列化为 JSON 后发布到指定主题
	PublishJSON(ctx context.Context, topic string, key string, value any) error
	// PublishAsync 异步入队发布；入队等待受 submit_timeout_seconds 约束，入队失败直接返回错误；成功仅表示任务已入队，不代表 Kafka 已确认
	PublishAsync(ctx context.Context, req PublishRequest) error
	// PublishBatchAsync 异步入队批量发布；入队失败直接返回错误，策略同 PublishAsync
	PublishBatchAsync(ctx context.Context, reqs []PublishRequest) error
	// PublishJSONAsync 序列化 JSON 后异步入队发布；入队失败直接返回错误，策略同 PublishAsync
	PublishJSONAsync(ctx context.Context, topic string, key string, value any) error
}

type Subscriptions interface {
	Subscribe(context.Context, task.Gate, string, ConsumerConfig, ConsumeHandler) error
}

// ConsumerStarter 只授予启动单个消费者的权限，生命周期由管理器负责。
type ConsumerStarter interface {
	// Start 启动消费者，handler 通过 ConsumeResult 返回处理结果
	Start(parentCtx context.Context, id string, cfg ConsumerConfig, handler ConsumeHandler) error
}

// ErrBrokerAckRequired 可靠投递必须等待 broker 确认。
var ErrBrokerAckRequired = errs.NewNoStack("kafka: 事件投递需要 broker 确认，请配置 required_acks=-1 或 1，且发布者须实现 WaitsForAck() bool")

// RequireBrokerAck 校验同步发布返回成功时是否已得到 broker 确认。
// 事件组件的自定义发布者也必须显式声明此能力，普通 Kafka 发布不受限制。
func RequireBrokerAck(p Sender) error {
	provider, ok := p.(interface{ WaitsForAck() bool })
	if !ok || !provider.WaitsForAck() {
		return errs.Sentinel(ErrBrokerAckRequired)
	}
	return nil
}
