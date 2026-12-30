package idempotencysetup

import (
	"context"

	database "github.com/hwwadmin/yomi-boot-infra/database/contract"
	"github.com/hwwadmin/yomi-boot-infra/distlock"
	"github.com/hwwadmin/yomi-boot-infra/idempotency"
	"github.com/hwwadmin/yomi-boot-infra/roundrobin"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/task"
)

func Schedule(r *app.Runtime, c BootConfig, name string, db database.Source, locks distlock.DistLockFactory, bind func(context.Context) context.Context) {
	service := idempotency.NewStaleCleaner(idempotency.NewRepository(db.Root), idempotency.StaleCleanerConfigFrom(c.ToConfig(), name))
	r.Manage("idempotency", app.Hooks{
		Entry: true,
		Bind:  bind,
		Start: func(_ context.Context, g task.Group) error {
			return service.Schedule(roundrobin.Managed(g), locks)
		},
	})
}
