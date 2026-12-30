package redissetup

import (
	"context"

	redisv9 "github.com/redis/go-redis/v9"

	"github.com/hwwadmin/yomi-boot-infra/redis"
	"github.com/hwwadmin/yomi-boot/app"
)

// Open 创建并托管一个连接池。命令、分布式锁和 Stream 可以共用该客户端。
func Open(ctx context.Context, r *app.Runtime, cfg redis.Config) (*redisv9.Client, error) {
	client, err := redis.NewClient(ctx, cfg)
	if err != nil {
		return nil, err
	}
	r.Manage("redis", app.Hooks{
		Close: func(context.Context) error { return client.Close() },
	})
	return client, nil
}
