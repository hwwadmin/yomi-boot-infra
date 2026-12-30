// Package standard 演示在组合根直接调用构造函数。实际项目只导入需要的组件。
package standard

import (
	"context"
	"fmt"
	"time"

	"github.com/hwwadmin/yomi-boot-infra/event"
	eventsetup "github.com/hwwadmin/yomi-boot-infra/event/setup"
	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	"github.com/hwwadmin/yomi-boot-infra/eventkafka"
	idempotencysetup "github.com/hwwadmin/yomi-boot-infra/idempotency/setup"
	broker "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	kafkasetup "github.com/hwwadmin/yomi-boot-infra/kafka/setup"
	"github.com/hwwadmin/yomi-boot-infra/oss"
	storage "github.com/hwwadmin/yomi-boot-infra/oss/contract"
	osssetup "github.com/hwwadmin/yomi-boot-infra/oss/setup"
	pprofsetup "github.com/hwwadmin/yomi-boot-infra/pprof/setup"
	stream "github.com/hwwadmin/yomi-boot-infra/redisstream/contract"
	redisstreamsetup "github.com/hwwadmin/yomi-boot-infra/redisstream/setup"
	preset "github.com/hwwadmin/yomi-boot-infra/standard"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/config"
)

type Config struct {
	preset.Config
	Kafka       kafkasetup.BootConfig
	Stream      redisstreamsetup.BootConfig
	Event       eventsetup.BootConfig
	Cleaner     idempotencysetup.BootConfig
	Storage     osssetup.BootConfig
	Diagnostics pprofsetup.BootConfig
}

func Load(path string) (Config, error) {
	var c Config
	sections := append(c.Sections(),
		config.Bind(kafkasetup.SectionKey, &c.Kafka),
		config.Bind(redisstreamsetup.SectionKey, &c.Stream),
		config.Bind(eventsetup.SectionKey, &c.Event),
		config.Bind(idempotencysetup.SectionKey, &c.Cleaner),
		config.Bind(osssetup.SectionKey, &c.Storage),
		config.Bind(pprofsetup.SectionKey, &c.Diagnostics))
	if err := config.Load(path, sections...); err != nil {
		return c, err
	}
	return c, c.Validate()
}

func (c Config) Validate() error {
	if err := c.Config.Validate(); err != nil {
		return err
	}
	publisher := c.Kafka.PublisherEnabledOrDefault()
	scheduler := c.Event.SchedulerConfig(publisher)
	if scheduler.OutboxEnabled || scheduler.InboxEnabled && scheduler.InboxReplay != event.ReplayOff {
		if !publisher || c.Kafka.ToPublisherConfig().RequiredAcksOrDefault() == 0 {
			return wire.ErrAckRequired
		}
	}
	jobs := scheduler.AnyEnabled() || c.Event.ReceiverEnabled || c.Cleaner.EnabledOrDefault()
	if (jobs || c.Event.PublisherEnabled) && !c.DB.EnabledOrDefault() {
		return fmt.Errorf("db.enabled is required")
	}
	if (jobs || c.Stream.PublisherEnabled || c.Stream.ConsumerEnabled) && !c.Redis.EnabledOrDefault() {
		return fmt.Errorf("redis.enabled is required")
	}
	return nil
}

type Services struct {
	*preset.Services
	Kafka     broker.Sender
	Consumers broker.Subscriptions
	Streams   stream.Sender
	Readers   stream.Subscriptions
	Outbox    *event.Publisher
	Inbox     *event.Receiver
	Storage   storage.Storage
}

func Open(ctx context.Context, r *app.Runtime, c Config) (*Services, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if c.Stream.ConsumerEnabled {
		if err := r.ValidateIntakeBlock(time.Duration(c.Stream.BlockMS) * time.Millisecond); err != nil {
			return nil, err
		}
	}
	base, err := preset.Open(ctx, r, c.Config)
	if err != nil {
		return nil, err
	}
	s := &Services{Services: base}
	ctx = s.Log.BindContext(ctx)
	if c.Diagnostics.EnabledOrDefault() {
		if err := pprofsetup.Listen(ctx, r, c.Diagnostics); err != nil {
			return nil, err
		}
	}
	if c.Storage.EnabledOrDefault() {
		s.Storage, err = oss.New(c.Storage.ToConfig())
		if err != nil {
			return nil, err
		}
	}
	if c.Cleaner.EnabledOrDefault() {
		idempotencysetup.Schedule(r, c.Cleaner, s.App.Name(), s.DB, s.Locks, s.Log.BindContext)
	}
	if c.Kafka.PublisherEnabledOrDefault() {
		s.Kafka, err = kafkasetup.OpenPublisher(ctx, r, c.Kafka)
		if err != nil {
			return nil, err
		}
	}
	if c.Kafka.ConsumerEnabledOrDefault() {
		s.Consumers, err = kafkasetup.OpenConsumer(ctx, r, c.Kafka)
		if err != nil {
			return nil, err
		}
	}
	if c.Stream.PublisherEnabled {
		s.Streams, err = redisstreamsetup.OpenPublisher(ctx, r, c.Stream, s.RedisClient)
		if err != nil {
			return nil, err
		}
	}
	if c.Stream.ConsumerEnabled {
		s.Readers, err = redisstreamsetup.OpenConsumer(r, c.Stream, s.RedisClient)
		if err != nil {
			return nil, err
		}
	}
	if err := s.events(r, c.Event); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Services) events(r *app.Runtime, c eventsetup.BootConfig) error {
	deps := event.Deps{
		AppName:         s.App.Name(),
		DB:              s.DB.Root,
		DbType:          s.DB.Dialect,
		TxExecutor:      s.Tx,
		IDGenerator:     s.IDs,
		Redis:           s.Redis,
		DistLockFactory: s.Locks,
	}
	var err error
	if c.PublisherEnabled {
		s.Outbox, err = event.NewOutboxPublisher(deps, c.ToConfig())
		if err != nil {
			return err
		}
	}
	if c.ReceiverEnabled {
		s.Inbox, err = event.NewInboxReceiver(deps, c.ToConfig())
		if err != nil {
			return err
		}
	}
	cfg := c.SchedulerConfig(s.Kafka != nil)
	if !cfg.AnyEnabled() {
		return nil
	}
	if s.Kafka != nil && (cfg.OutboxEnabled || cfg.InboxReplay != event.ReplayOff) {
		deps.Transport = eventkafka.Transport{Sender: s.Kafka}
	}
	scheduler, err := event.NewScheduler(deps, cfg)
	if err != nil {
		return err
	}
	eventsetup.Schedule(r, scheduler, s.Log.BindContext)
	return nil
}
