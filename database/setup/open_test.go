package dbsetup

import (
	"context"
	"errors"
	"strings"
	"testing"

	database "github.com/hwwadmin/yomi-boot-infra/database/contract"
	"github.com/hwwadmin/yomi-boot-infra/database/dbtest"
	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
	"github.com/hwwadmin/yomi-boot-infra/database/tx"
)

func TestLocalTxUsesBorrowedSource(t *testing.T) {
	root, cleanup := dbtest.New(t)
	defer cleanup()
	pool := root

	for _, kind := range []dialect.DbType{dialect.MySQL, dialect.Postgres} {
		t.Run(string(kind), func(t *testing.T) {
			executor, err := LocalTx(database.Source{Root: root, Dialect: kind})
			rollback := errors.New("intentional rollback")
			if err == nil {
				err = executor.Run(t.Context(), func(ctx context.Context) error {
					if _, err := tx.Require(ctx, root); err != nil {
						return err
					}
					return rollback
				})
			}
			if kind == dialect.MySQL && !errors.Is(err, rollback) {
				t.Fatal(err)
			}
			if kind == dialect.Postgres && (err == nil || !strings.Contains(err.Error(), "dialect")) {
				t.Fatalf("expected dialect mismatch, got %v", err)
			}
			if err = pool.PingContext(t.Context()); err != nil {
				t.Fatalf("borrowed pool closed: %v", err)
			}
		})
	}
}
