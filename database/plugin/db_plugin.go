package dbplugin

import (
	"context"

	db "github.com/hwwadmin/yomi-boot-infra/database"
	database "github.com/hwwadmin/yomi-boot-infra/database/contract"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/metrics/meter"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const DBName = "db"

func Definition() plugin.Definition {
	return plugin.Configured(DBName, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.EnabledOrDefault() {
			return plugin.Disabled(SectionKey + ".enabled=false")
		}
		return plugin.Spec{
			Mode:     plugin.ModeEnabled,
			Provides: []capability.Port{database.Primary.Port()},
			New: func() plugin.Unit {
				r := &plugin.MonitoredResource{}
				r.Open = func(ctx context.Context, s plugin.Scope) error {
					conn, err := db.Open(ctx, c.Config)
					if err != nil {
						return err
					}
					r.Release = func(context.Context) error { return conn.Close() }
					pool := conn.DB()
					r.Probe = pool.PingContext
					if m := meter.From(ctx); m != nil {
						m.Observe("db_pool_wait_total", func() meter.Sample { return meter.Sample{Value: float64(pool.Stats().WaitCount), Counter: true} })
						m.Observe("db_pool_wait_seconds_total", func() meter.Sample { return meter.Sample{Value: pool.Stats().WaitDuration.Seconds(), Counter: true} })
					}
					return plugin.Provide(s, database.Primary, database.Source{Root: pool, Dialect: conn.Type()})
				}
				return r
			},
		}
	}).ActivatedBy(SectionKey + ".enabled")
}
