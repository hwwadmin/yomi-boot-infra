package eventsetup

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/event"
	"github.com/hwwadmin/yomi-boot-infra/roundrobin"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/task"
)

// Schedule 只托管已经构造完成的调度器。
func Schedule(r *app.Runtime, s *event.Scheduler, bind func(context.Context) context.Context) {
	r.Manage("event-scheduler", app.Hooks{
		Entry: true,
		Bind:  bind,
		Start: func(_ context.Context, g task.Group) error { return s.Prepare(g.Active(), roundrobin.Managed(g)) },
		Drain: s.Drain,
		Close: func(context.Context) error { return s.Close() },
	})
}
