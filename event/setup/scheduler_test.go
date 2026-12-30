package eventsetup

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/distlock"
	"github.com/hwwadmin/yomi-boot-infra/event"
	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	"github.com/hwwadmin/yomi-boot-infra/snowflake/snowflaketest"
)

type unusedLocks struct{}

func (unusedLocks) GetLock(string, ...distlock.LockOption) distlock.Lock {
	panic("装配期间不应获取锁")
}

type transport bool

func (t transport) WaitsForAck() bool                    { return bool(t) }
func (transport) Send(context.Context, wire.Event) error { panic("unexpected send") }

func TestIndependentEventConstructors(t *testing.T) {
	deps := event.Deps{AppName: "test", DB: new(sql.DB), IDGenerator: snowflaketest.NewTestGenerator()}
	c := BootConfig{PublisherEnabled: true}
	if _, err := event.NewOutboxPublisher(deps, c.ToConfig()); err != nil {
		t.Fatal(err)
	}
	if c.SchedulerConfig(true).AnyEnabled() {
		t.Fatal("publisher started a scheduler")
	}
	c = BootConfig{InboxSchedulerEnabled: true}
	if c.SchedulerConfig(false).AnyEnabled() {
		t.Fatal("auto without work must not require storage")
	}
	deps.IDGenerator = nil
	deps.DistLockFactory = unusedLocks{}
	c.InboxCleanupEnabled = true
	if _, err := event.NewScheduler(deps, c.SchedulerConfig(false)); err != nil {
		t.Fatal(err)
	}
	deps.Transport = transport(false)
	if _, err := event.NewScheduler(deps, c.SchedulerConfig(true)); !errors.Is(err, wire.ErrAckRequired) {
		t.Fatal(err)
	}
	c.InboxReplay = event.ReplayOff
	if _, err := event.NewScheduler(deps, c.SchedulerConfig(true)); err != nil {
		t.Fatal(err)
	}
	deps.Transport = nil
	c.InboxReplay = event.ReplayRequired
	if _, err := event.NewScheduler(deps, c.SchedulerConfig(false)); err == nil {
		t.Fatal("required accepted missing transport")
	}
	deps.Transport = transport(true)
	if _, err := event.NewScheduler(deps, c.SchedulerConfig(true)); err != nil {
		t.Fatal(err)
	}
}
