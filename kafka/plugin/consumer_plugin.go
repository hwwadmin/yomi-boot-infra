package kafkaplugin

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/kafka"
	broker "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const ConsumerName = "kafka-consumer"

func ConsumerDefinition() plugin.Definition {
	return plugin.Configured(ConsumerName, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.ConsumerEnabledOrDefault() {
			return plugin.Disabled("kafka.consumer_enabled=false")
		}
		return plugin.Spec{
			Mode:     plugin.ModeEnabled,
			Provides: []capability.Port{broker.Consumers.Port()},
			New: func() plugin.Unit {
				r := &plugin.Resource{}
				r.Open = func(ctx context.Context, s plugin.Scope) error {
					manager, err := kafka.NewConsumerManager(ctx, c.ToConsumerManagerConfig())
					if err != nil {
						return err
					}
					r.Release = manager.CloseContext
					return plugin.Provide[broker.Subscriptions](s, broker.Consumers, struct{ broker.Subscriptions }{manager})
				}
				return r
			},
		}
	}).ActivatedBy(SectionKey + ".consumer_enabled")
}
