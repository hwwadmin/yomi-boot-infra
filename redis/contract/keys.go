package cache

import (
	"context"
	"time"

	"github.com/hwwadmin/yomi-boot/capability"
)

// Commands 表示 Redis 常用读写能力接口
type Commands interface {
	// OpsStr4Set 写入 Redis String 值，并按需设置过期时间；TTL 小于 0 时返回错误
	OpsStr4Set(ctx context.Context, key string, value string, ttl time.Duration) error
	// OpsStr4SetNoTTL 写入 Redis String 值，不设置过期时间
	OpsStr4SetNoTTL(ctx context.Context, key string, value string) error
	// OpsStr4SetJSON 将对象序列化为 JSON 后写入 Redis String；TTL 小于 0 时返回错误
	OpsStr4SetJSON(ctx context.Context, key string, value any, ttl time.Duration) error
	// OpsStr4SetJSONNoTTL 将对象序列化为 JSON 后写入 Redis String，不设置过期时间
	OpsStr4SetJSONNoTTL(ctx context.Context, key string, value any) error
	// OpsStr4Get 读取 Redis String 值
	OpsStr4Get(ctx context.Context, key string) (value string, exists bool, err error)
	// OpsStr4GetJSON 读取 Redis String 中的 JSON 值并反序列化到目标对象
	OpsStr4GetJSON(ctx context.Context, key string, target any) (exists bool, err error)
	// OpsHash4Set 写入 Redis Hash 字段并设置整键 TTL。0 取消过期，负值返回错误，空字段跳过写入。
	OpsHash4Set(ctx context.Context, key string, fields map[string]any, ttl time.Duration) error
	// OpsHash4Get 读取 Redis Hash 的单个字段值
	OpsHash4Get(ctx context.Context, key string, field string) (value string, exists bool, err error)
	// OpsHash4GetAll 读取 Redis Hash 的全部字段
	OpsHash4GetAll(ctx context.Context, key string) (values map[string]string, exists bool, err error)
	// OpsKey4Delete 删除一个或多个 Key
	OpsKey4Delete(ctx context.Context, keys ...string) error
	// OpsKey4Exists 判断指定 Key 是否存在
	OpsKey4Exists(ctx context.Context, key string) (bool, error)
	// OpsKey4Expire 为指定 Key 设置新的过期时间；TTL 小于等于 0 时返回错误
	OpsKey4Expire(ctx context.Context, key string, ttl time.Duration) (applied bool, err error)
	// OpsSet4Add 向 Redis Set 写入一个或多个成员
	OpsSet4Add(ctx context.Context, key string, members ...string) error
	// OpsSet4Remove 从 Redis Set 中移除一个或多个成员
	OpsSet4Remove(ctx context.Context, key string, members ...string) error
	// OpsScript4Eval 执行 Lua 脚本，keys 与 args 分别映射为 KEYS 与 ARGV
	OpsScript4Eval(ctx context.Context, script string, keys []string, args ...any) (any, error)
	// RunScript 先使用 EVALSHA，缓存缺失时执行一次 EVAL。
	RunScript(ctx context.Context, script string, keys []string, args ...any) (any, error)
	// OpsSet4Members 读取 Redis Set 中的全部成员
	OpsSet4Members(ctx context.Context, key string) ([]string, error)
}

var Service = capability.Define[Commands]("redis.service")
