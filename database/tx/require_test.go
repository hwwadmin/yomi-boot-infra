package tx

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/database/dbtest"
)

func TestRequireExactRoot(t *testing.T) {
	dbtest.Run(t, dbtest.SchemaFiles{}, func(t *testing.T, pool *sql.DB) {
		if _, err := pool.ExecContext(t.Context(), "CREATE TABLE tx_test_model(id BIGINT PRIMARY KEY,name varchar(80))"); err != nil {
			t.Fatal(err)
		}
		checkRequire(t, pool)
	})
}

func checkRequire(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, ctx := range []context.Context{t.Context(), WithContext(t.Context(), db, nil)} {
		if _, err := Require(ctx, db); !errors.Is(err, ErrTransactionRequired) {
			t.Fatalf("accepted ordinary connection: %v", err)
		}
	}
	other := dbtest.OtherPool(t)
	rollback := errors.New("force rollback")
	err := NewLocalRunner(db).Run(t.Context(), func(ctx context.Context) error {
		if _, err := Require(ctx, other); !errors.Is(err, ErrTransactionRequired) {
			return errors.New("accepted a derived root")
		}
		active, err := Require(ctx, db)
		if err != nil {
			return err
		}
		if _, err = active.ExecContext(ctx, "INSERT INTO tx_test_model VALUES(42,'rollback')"); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	var rows int64
	if err = db.QueryRow("SELECT COUNT(*) FROM tx_test_model WHERE 1=1").Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("rows=%d err=%v", rows, err)
	}
}
