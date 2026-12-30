package eventplugin

import (
	"github.com/hwwadmin/yomi-boot-infra/event"
	events "github.com/hwwadmin/yomi-boot-infra/eventapi/contract"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

// 调度器的传输需求同时用于配置角色、装配和初始化。Outbox 必须获得确认，
// 但不能因此改写 Inbox 自己的重放开关。
type transportPlan struct {
	policy event.ReplayPolicy
	guard  []capability.Port
}

func (c BootConfig) schedulerTransport() transportPlan {
	switch {
	case c.OutboxDispatchEnabled || c.InboxReplay == event.ReplayRequired:
		return transportPlan{policy: event.ReplayRequired}
	case !c.InboxSchedulerEnabled || c.InboxReplay == event.ReplayOff:
		return transportPlan{policy: event.ReplayOff}
	}
	plan := transportPlan{policy: event.ReplayAuto}
	if !c.InboxCleanupEnabled {
		// 仅有自动重放时，无传输就没有任务。只有普通传输时仍要进入确认校验。
		plan.guard = []capability.Port{events.Confirmed.Port(), events.Transport.Port()}
	}
	return plan
}

func (p transportPlan) apply(spec *plugin.Spec) {
	ack := events.Confirmed.Port()
	switch p.policy {
	case event.ReplayRequired:
		spec.Requires = append(spec.Requires, ack)
	case event.ReplayAuto:
		spec.Optional = append(spec.Optional, ack)
		spec.Advanced.Constraints = []plugin.Constraint{{IfPresent: events.Transport.Port(), Require: ack}}
		if len(p.guard) > 0 {
			spec.Advanced.RunIfAvailable = p.guard
			spec.Reason = "inbox_replay=auto without transport or cleanup"
		}
	}
}
