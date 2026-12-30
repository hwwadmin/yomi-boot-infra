// Package eventkafkaplugin 将 Kafka 发布能力装配为事件传输。
package eventkafkaplugin

import (
	"context"

	events "github.com/hwwadmin/yomi-boot-infra/eventapi/contract"
	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	"github.com/hwwadmin/yomi-boot-infra/eventkafka"
	broker "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	kafkaplugin "github.com/hwwadmin/yomi-boot-infra/kafka/plugin"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const Name = "kafka-event-transport"

// Definition 可单独移除或替换，不影响其他 Kafka 发送者。
// 只要选中本适配器，Init 就会核实配置承诺的全部能力，包括未被直接请求的确认能力。
func Definition() plugin.Definition {
	return plugin.Configured(Name, kafkaplugin.SectionKey, func(c *kafkaplugin.BootConfig) plugin.Spec {
		if !c.PublisherEnabledOrDefault() {
			return plugin.Disabled("kafka.publisher_enabled=false")
		}
		confirmed := c.ToPublisherConfig().RequiredAcksOrDefault() != 0
		outputs := []capability.Port{events.Transport.Port()}
		if confirmed {
			outputs = append(outputs, events.Confirmed.Port())
		}
		return plugin.Spec{
			Enabled: true, OnDemand: true, Provides: outputs, Requires: []capability.Port{broker.Publish.Port()},
			New: func() plugin.Unit { return eventTransport(confirmed) },
		}
	}).ActivatedBy()
}

func eventTransport(confirmed bool) plugin.Unit {
	return &plugin.Resource{Open: func(_ context.Context, s plugin.Scope) error {
		var transport wire.Transport = eventkafka.Transport{Sender: plugin.MustGet(s, broker.Publish)}
		if err := plugin.Provide(s, events.Transport, transport); err != nil || !confirmed {
			return err
		}
		if err := wire.RequireAck(transport); err != nil {
			return err
		}
		return plugin.Provide(s, events.Confirmed, transport)
	}}
}
