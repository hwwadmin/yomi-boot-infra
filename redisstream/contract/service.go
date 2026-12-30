package streamapi

import (
	"context"

	"github.com/hwwadmin/yomi-boot/task"
)

// Sender 只授予 Redis Stream 消息发送权限。
type Sender interface {
	// Add 向指定 stream 追加一条消息（字段 map）
	Add(ctx context.Context, stream string, values map[string]string) (id string, err error)
	// AddBytes 将 payload 写入默认字段后追加
	AddBytes(ctx context.Context, stream string, payload []byte) (id string, err error)
	// AddJSON 将对象序列化为 JSON 后写入默认字段并追加
	AddJSON(ctx context.Context, stream string, value any) (id string, err error)
	// AddAsync 异步入队发布；成功表示任务已进入工作池，不代表 Redis 已确认。入队失败直接返回错误
	AddAsync(ctx context.Context, stream string, values map[string]string) error
	// AddBytesAsync 异步入队字节载荷发布
	AddBytesAsync(ctx context.Context, stream string, payload []byte) error
	// AddJSONAsync 序列化 JSON 后异步入队发布
	AddJSONAsync(ctx context.Context, stream string, value any) error
}

type Subscriptions interface {
	Subscribe(context.Context, task.Gate, string, GroupConfig, Handler) error
}

// ConsumerStarter 只授予启动单个消费者的权限，生命周期由管理器负责。
type ConsumerStarter interface {
	// Start 同步确保消费组可用后启动消费循环；建组失败或管理器已 Close 时返回 error，同一 id 不可重复注册
	Start(parentCtx context.Context, id string, cfg GroupConfig, handler Handler) error
}
