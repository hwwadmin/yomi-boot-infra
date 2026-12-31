package dbtest

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
)

// SchemaFiles 指定两种方言各自的建表脚本。路径相对于调用测试的工作目录，空路径表示使用空库。
type SchemaFiles struct {
	MySQL    string
	Postgres string
}

// Run 在 MySQL 和 PostgreSQL 独立测试库运行相同用例。连接与库由子测试负责清理。
func Run(t *testing.T, files SchemaFiles, test func(*testing.T, *sql.DB)) {
	t.Helper()
	t.Run("mysql", func(t *testing.T) {
		var opts []Option
		if files.MySQL != "" {
			opts = append(opts, WithSQLFiles(files.MySQL))
		}
		pool, cleanup := New(t, opts...)
		t.Cleanup(cleanup)
		test(t, pool)
	})
	t.Run("postgres", func(t *testing.T) {
		port, name, cleanup := PostgresStartInfo(t)
		t.Cleanup(cleanup)
		dsn := fmt.Sprintf("host=%s port=%d dbname=%s user=%s password=%s sslmode=disable",
			Host, port, name, PostgresUser, PostgresPassword)
		pool, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Error(err)
			}
		})

		if files.Postgres != "" {
			script, err := os.ReadFile(files.Postgres)
			if err != nil {
				t.Fatal(err)
			}
			if stmt := strings.TrimSpace(string(script)); stmt != "" {
				ctx, cancel := context.WithTimeout(t.Context(), schemaTimeout)
				_, err = pool.ExecContext(ctx, stmt)
				cancel()
				if err != nil {
					t.Fatalf("dbtest: 执行建表脚本 %s 失败: %v", files.Postgres, err)
				}
			}
		}
		test(t, pool)
	})
}
