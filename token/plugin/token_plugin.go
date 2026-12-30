package tokenplugin

import (
	"context"

	lockkeys "github.com/hwwadmin/yomi-boot-infra/distlock/contract"
	cache "github.com/hwwadmin/yomi-boot-infra/redis/contract"
	"github.com/hwwadmin/yomi-boot-infra/token"
	tokens "github.com/hwwadmin/yomi-boot-infra/token/contract"
	redisstore "github.com/hwwadmin/yomi-boot-infra/token/redisstore"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const Name = "token"

func Definition() plugin.Definition {
	return plugin.Configured(Name, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.EnabledOrDefault() {
			return plugin.Disabled(SectionKey + ".enabled=false")
		}
		needs := []capability.Port{cache.Service.Port(), lockkeys.Factory.Port()}
		return plugin.Value(tokens.Service, needs, func(_ context.Context, s plugin.Scope) (tokens.TokenService, error) {
			store := redisstore.NewRedisStore(plugin.MustGet(s, cache.Service))
			return token.NewService(token.NewUUIDGenerator(), store, c.ToConfig(), plugin.MustGet(s, lockkeys.Factory)), nil
		}, nil)
	}).ActivatedBy(SectionKey + ".enabled")
}
