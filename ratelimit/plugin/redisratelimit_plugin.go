package redisratelimitplugin

import (
	"context"

	redisratelimit "github.com/hwwadmin/yomi-boot-infra/ratelimit"
	ratelimit "github.com/hwwadmin/yomi-boot-infra/ratelimit/contract"
	cache "github.com/hwwadmin/yomi-boot-infra/redis/contract"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const Name = "redisratelimit"

func Definition() plugin.Definition {
	return plugin.Configured(Name, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.EnabledOrDefault() {
			noop := plugin.Value(ratelimit.Limit, nil, func(context.Context, plugin.Scope) (redisratelimit.LimitService, error) {
				return redisratelimit.NewNoop(), nil
			}, nil)
			noop.Mode = plugin.ModeFallback
			return noop
		}
		return plugin.Spec{
			Mode:     plugin.ModeEnabled,
			Requires: []capability.Port{cache.Service.Port()},
			Provides: []capability.Port{ratelimit.Limit.Port(), ratelimit.Enforced.Port()},
			New: func() plugin.Unit {
				return &plugin.Resource{Open: func(_ context.Context, s plugin.Scope) error {
					service := redisratelimit.New(plugin.MustGet(s, cache.Service), c.ToConfig())
					if err := plugin.Provide(s, ratelimit.Limit, service); err != nil {
						return err
					}
					return plugin.Provide(s, ratelimit.Enforced, service)
				}}
			},
		}
	}).ActivatedBy(SectionKey + ".enabled")
}
