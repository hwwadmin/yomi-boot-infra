package idempotencyplugin

import (
	"context"

	database "github.com/hwwadmin/yomi-boot-infra/database/contract"
	"github.com/hwwadmin/yomi-boot-infra/distlock"
	lockkeys "github.com/hwwadmin/yomi-boot-infra/distlock/contract"
	"github.com/hwwadmin/yomi-boot-infra/idempotency"
	"github.com/hwwadmin/yomi-boot-infra/roundrobin"
	"github.com/hwwadmin/yomi-boot/boot/base"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const Name = "idempotency"

func Definition() plugin.Definition {
	return plugin.Configured(Name, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.EnabledOrDefault() {
			return plugin.Disabled(SectionKey + ".stale_cleaner_enabled=false")
		}
		return plugin.Spec{
			Entry:    plugin.Worker,
			Mode:     plugin.ModeEnabled,
			Requires: []capability.Port{base.App.Port(), database.Primary.Port(), lockkeys.Factory.Port()},
			New: func() plugin.Unit {
				return &cleaner{cfg: c.ToConfig()}
			},
		}
	}).ActivatedBy(SectionKey + ".stale_cleaner_enabled")
}

type cleaner struct {
	cfg     idempotency.Config
	service *idempotency.StaleCleaner
	locks   distlock.DistLockFactory
}

func (u *cleaner) Init(_ context.Context, s plugin.Scope) error {
	info := plugin.MustGet(s, base.App)
	src := plugin.MustGet(s, database.Primary)
	u.locks = plugin.MustGet(s, lockkeys.Factory)
	u.service = idempotency.NewStaleCleaner(idempotency.NewRepository(src.Root), idempotency.StaleCleanerConfigFrom(u.cfg, info.Name()))
	return nil
}

func (u *cleaner) Start(_ context.Context, g plugin.Tasks) error {
	return u.service.Schedule(roundrobin.Managed(g), u.locks)
}
func (u *cleaner) Close(context.Context) error { return nil }
