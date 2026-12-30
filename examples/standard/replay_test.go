package standard

import (
	"errors"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
)

var errInvalidConfig = errors.New("invalid event configuration")

const eventResources = `db: {enabled: true, type: mysql, host: localhost, port: 3306, user: demo, database: demo, max_open_conns: 5, max_idle_conns: 2, conn_max_lifetime_minutes: 10, conn_max_idle_time_minutes: 5}
redis: {enabled: true, addr: "127.0.0.1:6379"}
`

func TestReplayPolicyBeforeConnecting(t *testing.T) {
	const noAck = `kafka: {publisher_enabled: true, brokers: ["127.0.0.1:9092"], required_acks: 0, dial_timeout_seconds: 3}
`
	const confirmed = `kafka: {publisher_enabled: true, brokers: ["127.0.0.1:9092"], required_acks: 1, dial_timeout_seconds: 3}
`
	for _, tc := range []struct {
		name, broker, flags string
		want                error
	}{
		{"auto absent", "", "inbox_scheduler_enabled: true", nil},
		{"auto unconfirmed", noAck, "inbox_scheduler_enabled: true", wire.ErrAckRequired},
		{"auto confirmed", confirmed, "inbox_scheduler_enabled: true", nil},
		{"auto cleanup unconfirmed", noAck, "inbox_scheduler_enabled: true, inbox_cleanup_enabled: true", wire.ErrAckRequired},
		{"auto cleanup absent", "", "inbox_scheduler_enabled: true, inbox_cleanup_enabled: true", nil},
		{"off", noAck, "receiver_enabled: true, inbox_replay: off", nil},
		{"empty explicit scheduler", "", "inbox_scheduler_enabled: true, inbox_replay: off", errInvalidConfig},
		{"off cleanup only", noAck, "inbox_scheduler_enabled: true, inbox_cleanup_enabled: true, inbox_replay: off", nil},
		{"required without scheduler", confirmed, "receiver_enabled: true, inbox_replay: required", errInvalidConfig},
		{"cleanup without scheduler", "", "publisher_enabled: true, outbox_cleanup_enabled: true", errInvalidConfig},
		{"inactive dispatch", "", "publisher_enabled: true, fetch_size: -1", nil},
		{"invalid dispatch", confirmed, "outbox_dispatch_enabled: true, fetch_size: -1", errInvalidConfig},
		{"required absent", "", "inbox_scheduler_enabled: true, inbox_replay: required", wire.ErrAckRequired},
		{"required confirmed", confirmed, "inbox_scheduler_enabled: true, inbox_replay: required", nil},
		{"outbox unconfirmed", noAck, "outbox_dispatch_enabled: true, inbox_replay: off", wire.ErrAckRequired},
		{"outbox with cleanup unconfirmed", noAck, "outbox_dispatch_enabled: true, inbox_scheduler_enabled: true, inbox_cleanup_enabled: true, inbox_replay: off", wire.ErrAckRequired},
		{"outbox with cleanup confirmed", confirmed, "outbox_dispatch_enabled: true, inbox_scheduler_enabled: true, inbox_cleanup_enabled: true, inbox_replay: off", nil},
		{"invalid", "", "inbox_scheduler_enabled: true, inbox_replay: unknown", errInvalidConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(configFile(t, 8080, eventResources+tc.broker+"event: {"+tc.flags+"}\n"))
			if tc.want == errInvalidConfig && err != nil && !errors.Is(err, wire.ErrAckRequired) {
				return
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("configuration error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestAutoWithoutTransportNeedsNoStorage(t *testing.T) {
	cfg, err := Load(configFile(t, 8080, "event: {inbox_scheduler_enabled: true}"))
	if err != nil || cfg.Event.SchedulerConfig(false).AnyEnabled() {
		t.Fatal(err)
	}
	if _, err := Load(configFile(t, 8080, "event: {inbox_scheduler_enabled: true, inbox_cleanup_enabled: true}")); err == nil {
		t.Fatal("cleanup without database")
	}
}
