package pprofsetup

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/pprof"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/task"
)

// Listen 诊断监听不能替代业务入口。
func Listen(ctx context.Context, r *app.Runtime, c BootConfig) error {
	srv, err := pprof.Listen(ctx, c.ToConfig())
	if err != nil {
		return err
	}
	r.Manage("pprof", app.Hooks{
		Start: func(_ context.Context, g task.Group) error {
			return g.Serve("pprof", func(task.Work) error { return srv.Serve() })
		},
		Stop: srv.Stop, Close: func(context.Context) error { return srv.Close() },
	})
	return nil
}
