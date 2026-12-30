package httprecordsetup

import (
	"context"
	"fmt"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/config"
	"github.com/hwwadmin/yomi-boot/metrics/meter"
	"github.com/hwwadmin/yomi-boot/task"
)

func (c BootConfig) MemoryConfig() (httprecord.MemoryConfig, error) {
	var opts httprecord.MemoryConfig
	if c.ProviderOrDefault() != httprecord.ProviderMemory {
		return opts, fmt.Errorf("http_record: unsupported provider %q", c.Provider)
	}
	if err := config.Decode(c.Backend, &opts); err != nil {
		return opts, fmt.Errorf("http_record.backend: %w", err)
	}
	return opts, opts.Validate()
}

// OpenMemory 内存队列与消费者共享生命周期，消费者等应用就绪才开始处理记录。
func OpenMemory(r *app.Runtime, cfg httprecord.MemoryConfig, handler accesslog.Handler, bind func(context.Context) context.Context) (accesslog.Service, error) {
	if handler == nil {
		return nil, fmt.Errorf("http_record: missing handler")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	memory := httprecord.NewMemoryHttpRecordService(cfg.QueueSizeOrDefault())
	r.Manage("httprecord", app.Hooks{
		Bind: bind,
		Start: func(_ context.Context, g task.Group) error {
			return memory.Subscribe(g, cfg.WorkersOrDefault(), withTraceparent(handler))
		},
		Drain: memory.Drain,
		Close: func(ctx context.Context) error {
			memory.Close()
			if stats := memory.Stats(); stats.Discarded != 0 {
				if m := meter.From(ctx); m != nil {
					m.Add("http_record_discarded_total", uint64(stats.Discarded))
				}
				return fmt.Errorf("httprecord: discarded %d queued records", stats.Discarded)
			}
			return nil
		},
	})
	return memory, nil
}
