package eventplugin

import (
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"testing"

	database "github.com/hwwadmin/yomi-boot-infra/database/contract"
	"github.com/hwwadmin/yomi-boot-infra/distlock"
	locks "github.com/hwwadmin/yomi-boot-infra/distlock/contract"
	ids "github.com/hwwadmin/yomi-boot-infra/snowflake/contract"
	"github.com/hwwadmin/yomi-boot-infra/snowflake/snowflaketest"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/config"
	"github.com/hwwadmin/yomi-boot/plugin"
)

type roleScope map[capability.Port]any

func (s roleScope) Lookup(p capability.Port) (any, bool, error) {
	v, ok := s[p]
	return v, ok, nil
}

func (s roleScope) Publish(p capability.Port, value any) error {
	s[p] = value
	return nil
}

type unusedLocks struct{}

func (unusedLocks) GetLock(string, ...distlock.LockOption) distlock.Lock {
	panic("装配期间不应获取锁")
}

func TestRoleDependencies(t *testing.T) {
	for _, tc := range []struct {
		def       plugin.Definition
		body      string
		want      []string
		resources roleScope
	}{
		{PublisherDefinition(), "publisher_enabled: true", []string{"db.primary", "id.primary"}, roleScope{ids.Primary.Port(): snowflaketest.NewTestGenerator()}},
		{ReceiverDefinition(), "receiver_enabled: true", []string{"db.primary", "id.primary", "lock.factory", "redis.service", "tx.primary"}, nil},
		{SchedulerDefinition(), "inbox_scheduler_enabled: true, inbox_cleanup_enabled: true, inbox_replay: 'off'", []string{"db.primary", "lock.factory"}, roleScope{locks.Factory.Port(): unusedLocks{}}},
		{SchedulerDefinition(), "outbox_dispatch_enabled: true", []string{"db.primary", "event.transport.ack", "id.primary", "lock.factory", "tx.primary"}, nil},
	} {
		t.Run(tc.def.ID, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "event.yml")
			if err := os.WriteFile(file, []byte("event: {service_name: test, "+tc.body+"}"), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.LoadConfig(file, config.NewRegistry().Register(ConfigSection()))
			if err != nil {
				t.Fatal(err)
			}
			spec, err := tc.def.Select(cfg)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, p := range spec.Requires {
				got = append(got, p.Name())
			}
			slices.Sort(got)
			if spec.Mode != plugin.ModeEnabled || !slices.Equal(got, tc.want) {
				t.Fatalf("requires %v, want %v", got, tc.want)
			}
			if tc.resources == nil {
				return
			}
			tc.resources[database.Primary.Port()] = database.Source{Root: new(sql.DB)}
			unit := spec.New()
			if err := unit.Init(t.Context(), tc.resources); err != nil {
				t.Fatal(err)
			}
			if err := unit.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}
