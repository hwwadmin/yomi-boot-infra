package redisplugin

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/redis"
	cache "github.com/hwwadmin/yomi-boot-infra/redis/contract"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const (
	ClientName  = "redis"
	ServiceName = "redis-service"
)

func configured(id string, makeSpec func(redis.Config) plugin.Spec) plugin.Definition {
	return plugin.Configured(id, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.EnabledOrDefault() {
			return plugin.Disabled(SectionKey + ".enabled=false")
		}
		return makeSpec(c.ToConfig())
	})
}

// ClientDefinition 是唯一的连接池所有者。
func ClientDefinition() plugin.Definition {
	return configured(ClientName, func(cfg redis.Config) plugin.Spec {
		return plugin.Spec{
			Enabled:  true,
			Provides: []plugin.Port{cache.Client.Port()},
			New: func() plugin.Unit {
				r := &plugin.MonitoredResource{}
				r.Open = func(ctx context.Context, s plugin.Scope) error {
					client, err := redis.NewClient(ctx, cfg)
					if err != nil {
						return err
					}
					r.Release = func(context.Context) error { return client.Close() }
					r.Probe = func(ctx context.Context) error { return client.Ping(ctx).Err() }
					return plugin.Provide(s, cache.Client, client)
				}
				return r
			},
		}
	})
}

func ServiceDefinition() plugin.Definition {
	return configured(ServiceName, func(cfg redis.Config) plugin.Spec {
		return plugin.Value(cache.Service, []plugin.Port{cache.Client.Port()}, func(_ context.Context, s plugin.Scope) (redis.RedisService, error) {
			return redis.NewRedisHelper(plugin.MustGet(s, cache.Client), redis.WithCommandTimeout(cfg.CommandTimeout())), nil
		}, nil)
	}).ActivatedBy()
}
