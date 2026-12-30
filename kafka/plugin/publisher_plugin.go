package kafkaplugin

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/kafka"
	broker "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const PublisherName = "kafka-publisher"

func PublisherDefinition() plugin.Definition {
	return plugin.Configured(PublisherName, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.PublisherEnabledOrDefault() {
			return plugin.Disabled(SectionKey + ".publisher_enabled=false")
		}
		return plugin.Spec{
			Mode:     plugin.ModeEnabled,
			Provides: []capability.Port{broker.Publish.Port()},
			New: func() plugin.Unit {
				return &publisherUnit{config: c.ToPublisherConfig()}
			},
		}
	}).ActivatedBy(SectionKey + ".publisher_enabled")
}

type publisherUnit struct {
	config kafka.PublisherConfig
	pub    kafka.ManagedPublisher
}

// 保留确认语义，但不向调用方暴露 Close 和 Drain。
type sender struct{ broker.Sender }

func (s sender) WaitsForAck() bool { return broker.RequireBrokerAck(s.Sender) == nil }

func (u *publisherUnit) Init(ctx context.Context, s plugin.Scope) error {
	pub, err := kafka.NewPublisher(ctx, u.config)
	if err != nil {
		return err
	}
	u.pub = pub
	return plugin.Provide[broker.Sender](s, broker.Publish, sender{pub})
}

func (u *publisherUnit) Drain(ctx context.Context) error { return u.pub.Drain(ctx) }

func (u *publisherUnit) Close(context.Context) error {
	if u.pub == nil {
		return nil
	}
	return u.pub.Close()
}
