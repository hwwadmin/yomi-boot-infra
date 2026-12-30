package standard

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	events "github.com/hwwadmin/yomi-boot-infra/eventapi/contract"
	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	eventkafkaplugin "github.com/hwwadmin/yomi-boot-infra/eventkafka/plugin"
	broker "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	kafkaplugin "github.com/hwwadmin/yomi-boot-infra/kafka/plugin"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
	"github.com/hwwadmin/yomi-boot/web"
)

const eventResources = `db: {enabled: true, type: mysql, host: localhost, port: 3306, user: demo, database: demo, max_open_conns: 5, max_idle_conns: 2, conn_max_lifetime_minutes: 10, conn_max_idle_time_minutes: 5}
redis: {enabled: true, addr: "127.0.0.1:6379"}
`

func TestReplayPolicyAtBuild(t *testing.T) {
	const noAck = `kafka: {publisher_enabled: true, brokers: ["127.0.0.1:9092"], required_acks: 0, dial_timeout_seconds: 3}
`
	const confirmed = `kafka: {publisher_enabled: true, brokers: ["127.0.0.1:9092"], required_acks: 1, dial_timeout_seconds: 3}
`
	for _, tc := range []struct {
		name, broker, flags string
		want                error
	}{
		{"auto absent", "", "inbox_scheduler_enabled: true", nil},
		{"auto unconfirmed", noAck, "inbox_scheduler_enabled: true", app.ErrConflict},
		{"auto confirmed", confirmed, "inbox_scheduler_enabled: true", nil},
		{"auto cleanup unconfirmed", noAck, "inbox_scheduler_enabled: true, inbox_cleanup_enabled: true", app.ErrConflict},
		{"auto cleanup absent", "", "inbox_scheduler_enabled: true, inbox_cleanup_enabled: true", nil},
		{"off", noAck, "receiver_enabled: true, inbox_replay: off", nil},
		{"empty explicit scheduler", "", "inbox_scheduler_enabled: true, inbox_replay: off", app.ErrConfig},
		{"off cleanup only", noAck, "inbox_scheduler_enabled: true, inbox_cleanup_enabled: true, inbox_replay: off", nil},
		{"required without scheduler", confirmed, "receiver_enabled: true, inbox_replay: required", app.ErrConfig},
		{"cleanup without scheduler", "", "publisher_enabled: true, outbox_cleanup_enabled: true", app.ErrConfig},
		{"inactive dispatch", "", "publisher_enabled: true, fetch_size: -1", nil},
		{"invalid dispatch", confirmed, "outbox_dispatch_enabled: true, fetch_size: -1", app.ErrConfig},
		{"required absent", "", "inbox_scheduler_enabled: true, inbox_replay: required", app.ErrMissing},
		{"required confirmed", confirmed, "inbox_scheduler_enabled: true, inbox_replay: required", nil},
		{"outbox unconfirmed", noAck, "outbox_dispatch_enabled: true, inbox_replay: off", app.ErrMissing},
		{"outbox with cleanup unconfirmed", noAck, "outbox_dispatch_enabled: true, inbox_scheduler_enabled: true, inbox_cleanup_enabled: true, inbox_replay: off", app.ErrMissing},
		{"outbox with cleanup confirmed", confirmed, "outbox_dispatch_enabled: true, inbox_scheduler_enabled: true, inbox_cleanup_enabled: true, inbox_replay: off", nil},
		{"invalid", "", "inbox_scheduler_enabled: true, inbox_replay: unknown", app.ErrConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := extensionPlan(t, eventResources+tc.broker+"event: {"+tc.flags+"}\n")
			if !errors.Is(err, tc.want) {
				t.Fatalf("Build error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestEventRoleSelection(t *testing.T) {
	const broker = `kafka: {publisher_enabled: true, brokers: ["127.0.0.1:9092"], required_acks: 1, dial_timeout_seconds: 3}
`
	p, err := extensionPlan(t, eventResources+broker+"event: {outbox_dispatch_enabled: true}\n", "event-publisher", "event-receiver")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(p.CloseOrder, "event-scheduler") || p.Providers[events.Publisher.Port().Name()] != "" || p.Providers[events.Receiver.Port().Name()] != "" {
		t.Fatal(p)
	}
	p, err = extensionPlan(t, eventResources+"event: {receiver_enabled: true}\n")
	if err != nil || slices.Contains(p.CloseOrder, "event-scheduler") || p.Providers[events.Receiver.Port().Name()] != "event-receiver" {
		t.Fatal(err, p)
	}
	for _, role := range []struct{ key, id string }{
		{"inbox_scheduler_enabled", "event-scheduler"},
		{"outbox_dispatch_enabled", "event-scheduler"},
		{"receiver_enabled", "event-receiver"},
		{"publisher_enabled", "event-publisher"},
	} {
		_, err := extensionPlan(t, eventResources+broker+"event: {"+role.key+": true}\n", role.id)
		if !errors.Is(err, app.ErrConfig) {
			t.Fatal(role, err)
		}
	}
}

func TestIndependentEventTransport(t *testing.T) {
	// 业务 Kafka 发送允许不确认，可靠事件由另一个插件投递。
	const cfg = `snowflake: {worker_id: 1}
kafka: {publisher_enabled: true, brokers: ["127.0.0.1:9092"], required_acks: 0, dial_timeout_seconds: 3}
event: {outbox_dispatch_enabled: true, inbox_scheduler_enabled: true, inbox_replay: required}
`
	b := standard(t, 8082, cfg+eventResources)
	if err := b.Remove(eventkafkaplugin.Name); err != nil {
		t.Fatal(err)
	}
	replacement := plugin.Fixed("custom-transport", plugin.Value(events.Confirmed, nil, func(context.Context, plugin.Scope) (wire.Transport, error) { panic("dry run") }, nil))
	if err := b.Use(replacement, web.Wire(nil, func(context.Context, plugin.Scope) (web.Routing, error) { return web.Routing{}, nil })); err != nil {
		t.Fatal(err)
	}
	r, err := b.Build(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	plan := r.Plan()
	if plan.Providers[events.Confirmed.Port().Name()] != "custom-transport" || plan.Providers[broker.Publish.Port().Name()] != kafkaplugin.PublisherName {
		t.Fatal(plan.Providers)
	}
	for _, step := range plan.Steps {
		if step.ID == "event-scheduler" {
			if !slices.Contains(step.DependsOn, "custom-transport") || slices.Contains(step.DependsOn, kafkaplugin.PublisherName) {
				t.Fatal(step)
			}
			return
		}
	}
	t.Fatal("missing scheduler")
}

func TestAutoSchedulerSkippedWithoutWork(t *testing.T) {
	b := standard(t, 8082, "snowflake: {worker_id: 1}\nevent: {inbox_scheduler_enabled: true}\n")
	if err := b.Use(web.Wire(nil, func(context.Context, plugin.Scope) (web.Routing, error) { return web.Routing{}, nil })); err != nil {
		t.Fatal(err)
	}
	r, err := b.Build(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	p := r.Plan()
	if slices.Contains(p.CloseOrder, "event-scheduler") {
		t.Fatal(p.CloseOrder)
	}
	for _, skipped := range [][]app.Skip{p.Skipped, r.Snapshot().Skipped} {
		if !slices.ContainsFunc(skipped, func(s app.Skip) bool { return s.ID == "event-scheduler" && s.Reason != "" }) {
			t.Fatal(skipped)
		}
	}
}

func TestAutoReplayRejectsIncompatibleTransport(t *testing.T) {
	for _, cleanup := range []bool{false, true} {
		t.Run(fmt.Sprintf("cleanup=%t", cleanup), func(t *testing.T) {
			cfg := fmt.Sprintf("event: {inbox_scheduler_enabled: true, inbox_cleanup_enabled: %t}\n", cleanup)
			b := standard(t, 8082, "snowflake: {worker_id: 1}\n"+eventResources+cfg)
			wrong := capability.Define[string](events.Confirmed.Port().Name())
			source := plugin.Fixed("other", plugin.Value(wrong, nil, func(context.Context, plugin.Scope) (string, error) {
				panic("dry run")
			}, nil))
			if err := b.Use(source, web.Wire(nil, func(context.Context, plugin.Scope) (web.Routing, error) {
				return web.Routing{}, nil
			})); err != nil {
				t.Fatal(err)
			}
			_, err := b.Build(t.Context())
			if !errors.Is(err, app.ErrConflict) || !strings.Contains(err.Error(), wrong.Port().Name()) || !strings.Contains(err.Error(), "event-scheduler") {
				t.Fatalf("Build = %v, want scheduler transport conflict", err)
			}
		})
	}
}

func TestSchedulerRoleSurvivesPruning(t *testing.T) {
	absent := capability.Define[string]("other").Port()
	replay := []capability.Port{events.Transport.Port(), events.Confirmed.Port()}
	for _, tc := range []struct {
		name, flags string
		guard       []capability.Port
		want        error
	}{
		{"dispatch", "outbox_dispatch_enabled: true", []capability.Port{absent}, app.ErrConfig},
		{"required", "inbox_scheduler_enabled: true, inbox_replay: required", replay, app.ErrConfig},
		{"cleanup", "inbox_scheduler_enabled: true, inbox_cleanup_enabled: true", replay, app.ErrConfig},
		{"both", "outbox_dispatch_enabled: true, inbox_scheduler_enabled: true", replay, app.ErrConfig},
		{"unrelated guard", "inbox_scheduler_enabled: true", []capability.Port{absent}, app.ErrConfig},
		{"partial guard", "inbox_scheduler_enabled: true", replay[:1], app.ErrConfig},
		{"auto", "inbox_scheduler_enabled: true", replay, nil},
		{"active", "outbox_dispatch_enabled: true", []capability.Port{web.Routes.Port()}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := standard(t, 8082, "snowflake: {worker_id: 1}\nevent: {"+tc.flags+"}\n")
			spec := plugin.Spec{Mode: plugin.ModeEnabled, Entry: plugin.Worker, Advanced: plugin.AdvancedOptions{RunIfAvailable: tc.guard}, New: func() plugin.Unit { panic("dry run") }}
			replacement := plugin.Fixed("event-scheduler", spec).ActivatedBy("event.outbox_dispatch_enabled", "event.inbox_scheduler_enabled")
			if err := b.Replace("event-scheduler", replacement); err != nil {
				t.Fatal(err)
			}
			if err := b.Use(web.Wire(nil, func(context.Context, plugin.Scope) (web.Routing, error) { return web.Routing{}, nil })); err != nil {
				t.Fatal(err)
			}
			r, err := b.Build(t.Context())
			if !errors.Is(err, tc.want) || err != nil && !strings.Contains(err.Error(), "event.") {
				t.Fatalf("Build = %v, want %v", err, tc.want)
			}
			if err == nil && slices.Contains(r.Plan().CloseOrder, "event-scheduler") != (tc.name == "active") {
				t.Fatal(r.Plan())
			}
		})
	}
}
