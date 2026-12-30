// Package redislock Fail Fast 初始化
//
// @author zwei
package redislock

import (
	redisv9 "github.com/redis/go-redis/v9"

	"github.com/hwwadmin/yomi-boot-infra/distlock"
	"github.com/hwwadmin/yomi-boot/logger"
)

// MustNewFactory 创建分布式锁工厂，失败时 log + panic
func MustNewFactory(client *redisv9.Client, opts ...distlock.ServiceOption) distlock.DistLockFactory {
	factory, err := NewFactory(client, opts...)
	if err != nil {
		logger.ErrorWithoutCtx("distlock 初始化失败", "error", err)
		panic(err)
	}
	return factory
}
