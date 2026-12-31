package sqlkit_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	db "github.com/hwwadmin/yomi-boot-infra/database"
	"github.com/hwwadmin/yomi-boot-infra/database/dbtest"
	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
	"github.com/hwwadmin/yomi-boot-infra/database/sqlkit"
	"github.com/hwwadmin/yomi-boot-infra/database/sqlmeta"
)

// 表没有软删除或审计列，业务条件和 ID 过滤列都由调用方提供。
func TestPageAndBatch(t *testing.T) {
	schema := filepath.Join(t.TempDir(), "sample.sql")
	const ddl = "CREATE TABLE sample (id BIGINT PRIMARY KEY, owner_id BIGINT, label VARCHAR(20));"
	if err := os.WriteFile(schema, []byte(ddl), 0o600); err != nil {
		t.Fatal(err)
	}
	dbtest.Run(t, dbtest.SchemaFiles{MySQL: schema, Postgres: schema}, func(t *testing.T, pool *sql.DB) {
		ctx := t.Context()
		if _, err := sqlkit.Exec(ctx, pool, "INSERT INTO sample VALUES (1, 7, ?), (2, 8, ?), (3, 7, ?)", "a_%", "axb", "a_%"); err != nil {
			t.Fatal(err)
		}
		_, err := sqlkit.Exec(ctx, pool, "INSERT INTO sample (id) VALUES (?)", 1)
		if !db.IsDuplicateKeyFor(pool, err) {
			t.Fatalf("duplicate key: %v", err)
		}
		precision := time.Second
		if sqlmeta.Info(pool).Dialect == dialect.Postgres {
			precision = time.Millisecond
		}
		now := sqlkit.NowUTC(pool, time.Second, time.Millisecond)
		if now.Location() != time.UTC || now != now.Truncate(precision) {
			t.Fatalf("precision: %v", now)
		}

		var f sqlkit.Filter
		f.AndLike("label LIKE ?", "a_%")
		ids := make([]int64, 501)
		ids[0], ids[500] = 7, 7
		if err := f.AndIDs(pool, "owner_id", ids); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			page int
			want []int64
		}{{1, []int64{3}}, {2, []int64{1}}, {3, []int64{}}} {
			rows, total, err := sqlkit.PageByID(ctx, pool, sqlkit.Scalar[int64], "id", "sample", f, tc.page, 1, sqlkit.OrderDesc("id"))
			if err != nil || total != 2 || rows == nil || !slices.Equal(rows, tc.want) {
				t.Fatalf("page %d: %v/%d %v", tc.page, rows, total, err)
			}
		}
		all, n, err := sqlkit.PageByID(ctx, pool, sqlkit.Scalar[int64], "id", "sample", sqlkit.Filter{}, 2, 2, sqlkit.OrderAsc("id"))
		if err != nil || n != 3 || !slices.Equal(all, []int64{3}) {
			t.Fatalf("unfiltered: %v %d %v", all, n, err)
		}
		var empty sqlkit.Filter
		if err := empty.AndIDs(pool, "owner_id", nil); err != nil {
			t.Fatal(err)
		}
		if _, n, err := sqlkit.Page(ctx, pool, sqlkit.Scalar[int64], "id", "FROM sample WHERE id > 0", empty, 1, 10, sqlkit.OrderAsc("id")); err != nil || n != 0 {
			t.Fatalf("empty IDs: %d %v", n, err)
		}
		// 第一批包含 id=1，第二批再次传入 id=1，结果中只能出现一次。
		for n := range ids {
			ids[n] = int64(n + 1)
		}
		ids[500] = 1
		rows, err := sqlkit.ByIDs(ctx, pool, sqlkit.Scalar[int64], "SELECT id FROM sample WHERE id IN", " ORDER BY id", ids)
		if err != nil || !slices.Equal(rows, []int64{1, 2, 3}) {
			t.Fatalf("ByIDs: %v %v", rows, err)
		}
	})
}
