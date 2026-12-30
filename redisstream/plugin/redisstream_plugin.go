package redisstreamplugin

import (
	"context"
	"time"

	"github.com/hwwadmin/yomi-boot-infra/redis"
	"github.com/hwwadmin/yomi-boot-infra/redisstream"
	stream "github.com/hwwadmin/yomi-boot-infra/redisstream/contract"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const (
	PublisherName = "redisstream-publisher"
	ConsumerName  = "redisstream-consumer"
)

func PublisherDefinition() plugin.Definition {
	return plugin.Configured(PublisherName, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.PublisherEnabled {
			return plugin.Disabled("redis_stream.publisher_enabled=false")
		}
		cfg := c.publisherConfig()
		return plugin.Spec{
			Mode:     plugin.ModeEnabled,
			Requires: []capability.Port{redis.Client.Port()},
			Provides: []capability.Port{stream.Publish.Port()},
			New:      func() plugin.Unit { return &publisherUnit{config: cfg} },
		}
	}).ActivatedBy(SectionKey + ".publisher_enabled")
}

func ConsumerDefinition() plugin.Definition {
	return plugin.Configured(ConsumerName, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.ConsumerEnabled {
			return plugin.Disabled("redis_stream.consumer_enabled=false")
		}
		cfg := c.consumerConfig()
		return plugin.Spec{
			Mode:     plugin.ModeEnabled,
			Requires: []capability.Port{redis.Client.Port()},
			Provides: []capability.Port{stream.Consumers.Port()},
			Advanced: plugin.AdvancedOptions{IntakeBlock: time.Duration(cfg.BlockMS) * time.Millisecond},
			New:      func() plugin.Unit { return subscriptions(cfg) },
		}
	}).ActivatedBy(SectionKey + ".consumer_enabled")
}

func subscriptions(cfg redisstream.Config) plugin.Unit {
	r := &plugin.Resource{}
	r.Open = func(_ context.Context, s plugin.Scope) error {
		manager, err := redisstream.NewSubscriptions(cfg, plugin.MustGet(s, redis.Client))
		if err != nil {
			return err
		}
		r.Release = func(context.Context) error { return manager.Close() }
		return plugin.Provide[stream.Subscriptions](s, stream.Consumers, struct{ stream.Subscriptions }{manager})
	}
	return r
}

type publisherUnit struct {
	config redisstream.Config
	pub    redisstream.ManagedPublisher
}

func (u *publisherUnit) Init(ctx context.Context, s plugin.Scope) error {
	pub, err := redisstream.NewManagedPublisher(ctx, u.config, plugin.MustGet(s, redis.Client))
	if err != nil {
		return err
	}
	u.pub = pub
	return plugin.Provide[stream.Sender](s, stream.Publish, struct{ stream.Sender }{pub})
}

func (u *publisherUnit) Drain(ctx context.Context) error { return u.pub.Drain(ctx) }
func (u *publisherUnit) Close(context.Context) error {
	if u.pub == nil {
		return nil
	}
	return u.pub.Close()
}
