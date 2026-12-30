package httprecordsetup

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/task"
	"github.com/hwwadmin/yomi-boot/traceid"
)

type producer struct {
	service  accesslog.Service
	produced chan struct{}
}

func (p *producer) Start(_ context.Context, g task.Group) error {
	return g.Loop("write", func(w task.Work) error {
		for range 20 {
			p.service.Handle(w.Active, &accesslog.Record{TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", Path: "/demo"})
		}
		close(p.produced)
		<-w.Intake.Done()
		return nil
	})
}

func TestMemoryConsumerRoundTripAndDrain(t *testing.T) {
	p := &producer{produced: make(chan struct{})}
	received := make(chan string, 20)
	release := make(chan struct{})
	handler := func(ctx context.Context, r *accesslog.Record) accesslog.Result {
		<-release
		if traceid.FromContext(ctx) != r.TraceParent {
			t.Error("traceparent lost")
		}
		received <- r.Path
		return accesslog.HandleOK()
	}
	r := app.New(app.Options{}, func(_ context.Context, r *app.Runtime) error {
		cfg := BootConfig{Backend: map[string]any{"workers": 2, "queue_size": 32}}
		opts, err := cfg.MemoryConfig()
		if err != nil {
			return err
		}
		service, err := OpenMemory(r, opts, handler, nil)
		if err != nil {
			return err
		}
		p.service = service
		r.Manage("producer", app.Hooks{Entry: true, Start: p.Start})
		return nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	go func() { _ = r.Run(ctx) }()
	select {
	case <-p.produced:
	case <-ctx.Done():
		t.Fatal(r.Snapshot())
	}
	if s := r.Snapshot(); s.Tasks["httprecord"] != 2 {
		t.Fatal(s)
	}
	r.RequestStop(nil)
	close(release)
	if err := r.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if s := r.Snapshot(); s.Tasks["httprecord"] != 0 || s.Resources["httprecord"] != app.Released {
		t.Fatal(s)
	}
	if len(received) != 20 {
		t.Fatalf("drained %d of 20", len(received))
	}
}

func TestMemoryRequiresHandler(t *testing.T) {
	_, err := OpenMemory(nil, httprecord.MemoryConfig{}, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "handler") {
		t.Fatal(err)
	}
}

// TestResolveConsumerGroupID 验证消费组显式配置优先、未配置按应用名派生
func TestResolveConsumerGroupID(t *testing.T) {
	cases := []struct {
		name       string
		configured string
		appName    string
		want       string
	}{
		{name: "显式配置优先", configured: " custom-group ", appName: "demo", want: "custom-group"},
		{name: "按应用名派生", appName: "demo", want: "demo-httprecord"},
		{name: "应用名为空退化为 httprecord", want: "httprecord"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveConsumerGroupID(tc.configured, tc.appName); got != tc.want {
				t.Fatalf("resolveConsumerGroupID() = %q，期望 %q", got, tc.want)
			}
		})
	}
}

func TestMemoryConsumerWaitsForReadiness(t *testing.T) {
	called := make(chan struct{}, 1)
	sink := func(context.Context, *accesslog.Record) accesslog.Result {
		called <- struct{}{}
		return accesslog.HandleOK()
	}
	cause := errors.New("listener start failed")
	r := app.New(app.Options{}, func(ctx context.Context, r *app.Runtime) error {
		service, err := OpenMemory(r, httprecord.MemoryConfig{}, sink, nil)
		if err != nil {
			return err
		}
		service.Handle(ctx, &accesslog.Record{Path: "/early"})
		r.Manage("entry", app.Hooks{Entry: true, Start: func(context.Context, task.Group) error { return cause }})
		return nil
	})
	// 队列已启动，但业务入口启动失败。放行前的记录必须计作丢弃。
	if err := r.Run(t.Context()); !errors.Is(err, cause) || !strings.Contains(err.Error(), "discarded 1") || len(called) != 0 || r.Snapshot().Components["http_record_discarded_total"].Value != 1 {
		t.Fatalf("calls=%d err=%v", len(called), err)
	}
}

// 放行后最后一个请求可能先于消费协程获得调度。
func TestImmediateStopDrainsRecordsAcceptedBeforeReady(t *testing.T) {
	received := make(chan string, 1)
	r := app.New(app.Options{ShutdownTimeout: time.Second}, func(ctx context.Context, r *app.Runtime) error {
		service, err := OpenMemory(r, httprecord.MemoryConfig{}, func(_ context.Context, record *accesslog.Record) accesslog.Result {
			received <- record.Path
			return accesslog.HandleOK()
		}, nil)
		if err != nil {
			return err
		}
		service.Handle(ctx, &accesslog.Record{Path: "/early"})
		r.Manage("producer", app.Hooks{Entry: true, Start: func(_ context.Context, g task.Group) error {
			return g.Loop("stop", func(task.Work) error { r.RequestStop(nil); return nil })
		}})
		return nil
	})
	if err := r.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(received) != 1 || <-received != "/early" {
		t.Fatal("record lost")
	}
}

// 一个消费者正写入，一条记录仍在排队。强停时先取消写入，再统计未处理的记录。
func TestMemoryDrainTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		writing := make(chan struct{})
		r := app.New(app.Options{ShutdownTimeout: 4 * time.Second}, func(ctx context.Context, r *app.Runtime) error {
			handler := func(ctx context.Context, _ *accesslog.Record) accesslog.Result {
				close(writing)
				<-ctx.Done()
				return accesslog.HandleRetry()
			}
			service, err := OpenMemory(r, httprecord.MemoryConfig{Workers: 1}, handler, nil)
			if err != nil {
				return err
			}
			service.Handle(ctx, &accesslog.Record{Path: "/writing"})
			service.Handle(ctx, &accesslog.Record{Path: "/queued"})
			r.Manage("producer", app.Hooks{Entry: true, Start: func(_ context.Context, g task.Group) error {
				return g.Loop("stop", func(task.Work) error {
					<-writing
					r.RequestStop(nil)
					return nil
				})
			}})
			return nil
		})
		err := r.Run(t.Context())
		s := r.Snapshot()
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, app.ErrBusy) ||
			!strings.Contains(err.Error(), "discarded 1") || s.Components["http_record_discarded_total"].Value != 1 ||
			s.Tasks["httprecord"] != 0 || s.Shutdown.Elapsed != 2*time.Second {
			t.Fatal(err, s)
		}
	})
}
