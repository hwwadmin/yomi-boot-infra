package dbplugin

import (
	"context"
	"errors"
	"testing"

	database "github.com/hwwadmin/yomi-boot-infra/database/contract"
	"github.com/hwwadmin/yomi-boot-infra/database/dbtest"
	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
	"github.com/hwwadmin/yomi-boot-infra/database/tx"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

func TestLocalTxUsesBorrowedSource(t *testing.T) {
	root, cleanup := dbtest.New(t)
	defer cleanup()
	pool := root

	for _, kind := range []dialect.DbType{dialect.MySQL, dialect.Postgres} {
		t.Run(string(kind), func(t *testing.T) {
			b := app.New(app.Options{AllowNoEntry: true})
			if err := b.Use(Definition(), TxDefinition()); err != nil {
				t.Fatal(err)
			}
			source := plugin.Value(database.Primary, nil, func(context.Context, plugin.Scope) (database.Source, error) {
				return database.Source{Root: root, Dialect: kind}, nil
			}, nil)
			if err := b.Replace(DBName, plugin.Fixed(DBName, source)); err != nil {
				t.Fatal(err)
			}
			if err := b.Replace(TxName, plugin.Fixed(TxName, LocalTx())); err != nil {
				t.Fatal(err)
			}
			rollback := errors.New("intentional rollback")
			probe := &plugin.Resource{Open: func(ctx context.Context, s plugin.Scope) error {
				executor := plugin.MustGet(s, database.Tx)
				return executor.Run(ctx, func(ctx context.Context) error {
					if _, err := tx.Require(ctx, root); err != nil {
						return err
					}
					return rollback
				})
			}}
			if err := b.Use(plugin.Fixed("probe", plugin.Spec{Mode: plugin.ModeEnabled, Requires: []capability.Port{database.Tx.Port()}, New: func() plugin.Unit { return probe }})); err != nil {
				t.Fatal(err)
			}
			r, err := b.Build(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			err = r.Run(t.Context())
			var failure *app.LifecycleError
			if !errors.As(err, &failure) {
				t.Fatal(err)
			}
			if kind == dialect.MySQL && !errors.Is(err, rollback) {
				t.Fatal(err)
			}
			if kind == dialect.Postgres && failure.PluginID != TxName {
				t.Fatalf("expected dialect mismatch, got %v", err)
			}
			if err = pool.PingContext(t.Context()); err != nil {
				t.Fatalf("borrowed pool closed: %v", err)
			}
		})
	}
}
