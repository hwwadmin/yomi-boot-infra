package eventplugin

import (
	"context"
	"strings"

	database "github.com/hwwadmin/yomi-boot-infra/database/contract"
	lockkeys "github.com/hwwadmin/yomi-boot-infra/distlock/contract"
	"github.com/hwwadmin/yomi-boot-infra/event"
	events "github.com/hwwadmin/yomi-boot-infra/eventapi/contract"
	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	cache "github.com/hwwadmin/yomi-boot-infra/redis/contract"
	"github.com/hwwadmin/yomi-boot-infra/roundrobin"
	ids "github.com/hwwadmin/yomi-boot-infra/snowflake/contract"
	"github.com/hwwadmin/yomi-boot/boot/base"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const (
	PublisherName = "event-publisher"
	ReceiverName  = "event-receiver"
	SchedulerName = "event-scheduler"
)

func persistence(cfg event.Config, ports ...capability.Port) []capability.Port {
	if strings.TrimSpace(cfg.ServiceName) == "" {
		ports = append(ports, base.App.Port())
	}
	return append(ports, database.Primary.Port())
}

func dependencies(s plugin.Scope, cfg event.Config) event.Deps {
	src := plugin.MustGet(s, database.Primary)
	deps := event.Deps{DB: src.Root, DbType: src.Dialect}
	if strings.TrimSpace(cfg.ServiceName) == "" {
		deps.AppName = plugin.MustGet(s, base.App).Name()
	}
	return deps
}

func PublisherDefinition() plugin.Definition {
	return plugin.Configured(PublisherName, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.PublisherEnabled {
			return plugin.Disabled(SectionKey + ".publisher_enabled=false")
		}
		cfg := c.ToConfig()
		return plugin.Value(events.Publisher, persistence(cfg, ids.Primary.Port()), func(_ context.Context, s plugin.Scope) (events.Sender, error) {
			deps := dependencies(s, cfg)
			deps.IDGenerator = plugin.MustGet(s, ids.Primary)
			return event.NewOutboxPublisher(deps, cfg)
		}, nil)
	}).ActivatedBy(SectionKey + ".publisher_enabled")
}

func ReceiverDefinition() plugin.Definition {
	return plugin.Configured(ReceiverName, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.ReceiverEnabled {
			return plugin.Disabled(SectionKey + ".receiver_enabled=false")
		}
		cfg := c.ToConfig()
		needs := persistence(cfg, database.Tx.Port(), ids.Primary.Port(), lockkeys.Factory.Port(), cache.Service.Port())
		return plugin.Value(events.Receiver, needs, func(_ context.Context, s plugin.Scope) (wire.Receiver, error) {
			deps := dependencies(s, cfg)
			deps.TxExecutor = plugin.MustGet(s, database.Tx)
			deps.IDGenerator = plugin.MustGet(s, ids.Primary)
			deps.DistLockFactory = plugin.MustGet(s, lockkeys.Factory)
			deps.Redis = plugin.MustGet(s, cache.Service)
			return event.NewInboxReceiver(deps, cfg)
		}, nil)
	}).ActivatedBy(SectionKey + ".receiver_enabled")
}

func SchedulerDefinition() plugin.Definition {
	return plugin.Configured(SchedulerName, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.OutboxDispatchEnabled && !c.InboxSchedulerEnabled {
			return plugin.Disabled("event scheduler disabled")
		}
		cfg := c.schedulerConfig()
		spec := plugin.Spec{
			Entry:    plugin.Worker,
			Enabled:  true,
			Requires: persistence(cfg, lockkeys.Factory.Port()),
			New:      func() plugin.Unit { return &unit{cfg: cfg} },
		}
		if cfg.OutboxEnabled {
			spec.Requires = append(spec.Requires, database.Tx.Port(), ids.Primary.Port())
		}
		if cfg.OutboxEnabled || cfg.InboxReplay == event.ReplayRequired {
			spec.Requires = append(spec.Requires, events.Confirmed.Port())
		} else if cfg.InboxReplay != event.ReplayOff {
			spec.Optional = []capability.Port{events.Confirmed.Port()}
			spec.RunIfAvailable = c.replayGuard()
			if len(spec.RunIfAvailable) != 0 {
				spec.Reason = "inbox_replay=auto without transport or cleanup"
			}
			spec.Constraints = []plugin.Constraint{{IfPresent: events.Transport.Port(), Require: events.Confirmed.Port()}}
		}
		return spec
	}).ActivatedBy(SectionKey+".outbox_dispatch_enabled", SectionKey+".inbox_scheduler_enabled")
}

type unit struct {
	cfg       event.Config
	scheduler *event.Scheduler
}

func (u *unit) Init(_ context.Context, s plugin.Scope) error {
	deps := dependencies(s, u.cfg)
	if u.cfg.OutboxEnabled {
		deps.TxExecutor = plugin.MustGet(s, database.Tx)
		deps.IDGenerator = plugin.MustGet(s, ids.Primary)
	}
	deps.DistLockFactory = plugin.MustGet(s, lockkeys.Factory)
	if u.cfg.OutboxEnabled || u.cfg.InboxReplay == event.ReplayRequired {
		deps.Transport = plugin.MustGet(s, events.Confirmed)
	} else if u.cfg.InboxReplay != event.ReplayOff {
		pub, _, err := plugin.Find(s, events.Confirmed)
		if err != nil {
			return err
		}
		deps.Transport = pub
	}
	scheduler, err := event.NewScheduler(deps, u.cfg)
	u.scheduler = scheduler
	return err
}

func (u *unit) Start(_ context.Context, g plugin.Tasks) error {
	return u.scheduler.Prepare(g.Active(), roundrobin.Managed(g))
}
func (u *unit) Drain(ctx context.Context) error { return u.scheduler.Drain(ctx) }
func (u *unit) Close(context.Context) error {
	if u.scheduler == nil {
		return nil
	}
	return u.scheduler.Close()
}
