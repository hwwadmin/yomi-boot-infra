package diagnostics_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	eventsetup "github.com/hwwadmin/yomi-boot-infra/event/setup"
	pprofsetup "github.com/hwwadmin/yomi-boot-infra/pprof/setup"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/config"
	"github.com/hwwadmin/yomi-boot/task"
)

func TestDiagnosticListenerDoesNotReplaceWorker(t *testing.T) {
	for _, withWorker := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "app.yml")
		if err := os.WriteFile(path, []byte("pprof: {enabled: true, addr: '127.0.0.1:0'}\nevent: {inbox_scheduler_enabled: true, inbox_replay: auto}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		var p pprofsetup.BootConfig
		var e eventsetup.BootConfig
		if err := config.Load(path, config.Bind(pprofsetup.SectionKey, &p), config.Bind(eventsetup.SectionKey, &e)); err != nil {
			t.Fatal(err)
		}
		if sched := e.SchedulerConfig(false); sched.AnyEnabled() {
			t.Fatal(sched)
		}
		var running bool
		r := app.New(app.Options{}, func(ctx context.Context, r *app.Runtime) error {
			if err := pprofsetup.Listen(ctx, r, p); err != nil {
				return err
			}
			if withWorker {
				r.Manage("work", app.Hooks{Entry: true, Start: func(_ context.Context, g task.Group) error {
					return g.Loop("once", func(task.Work) error {
						s := r.Snapshot()
						running = s.State == app.Running && s.Tasks["pprof"] == 1
						r.RequestStop(nil)
						return nil
					})
				}})
			}
			return nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err := r.Run(ctx)
		cancel()
		s := r.Snapshot()
		if !withWorker {
			if !errors.Is(err, app.ErrConfig) || s.Resources["pprof"] != app.Released {
				t.Fatalf("diagnostic-only runtime: %v, %+v", err, s)
			}
		} else if err != nil || !running || s.Resources["pprof"] != app.Released || s.Tasks["pprof"] != 0 {
			t.Fatalf("worker and pprof: %v, %+v", err, s)
		}
	}
}
