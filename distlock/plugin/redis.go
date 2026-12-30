// Package lockplugin 使用已有的 Redis 客户端提供分布式锁。
package lockplugin

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/distlock"
	locks "github.com/hwwadmin/yomi-boot-infra/distlock/contract"
	cache "github.com/hwwadmin/yomi-boot-infra/redis/contract"
	redisplugin "github.com/hwwadmin/yomi-boot-infra/redis/plugin"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const Name = "redis-lock"

// Definition 借用 Redis 的配置和连接，连接的释放由客户端插件负责。
func Definition() plugin.Definition {
	return plugin.Configured(Name, redisplugin.SectionKey, func(c *redisplugin.BootConfig) plugin.Spec {
		if !c.EnabledOrDefault() {
			return plugin.Disabled(redisplugin.SectionKey + ".enabled=false")
		}
		return plugin.Value(locks.Factory, []plugin.Port{cache.Client.Port()}, func(_ context.Context, s plugin.Scope) (distlock.DistLockFactory, error) {
			return distlock.NewFactory(plugin.MustGet(s, cache.Client))
		}, nil)
	}).ActivatedBy()
}
