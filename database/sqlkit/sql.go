// Package sqlkit 使用参数化 SQL，按连接池复用上下文中的事务。SQL 模板与列映射由调用方提供。
package sqlkit

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
	"github.com/hwwadmin/yomi-boot-infra/database/sqlmeta"
	"github.com/hwwadmin/yomi-boot-infra/database/tx"
	"github.com/hwwadmin/yomi-boot/logger"
)

// Bind 仅用于固定 SQL 模板，模板中的问号全部为参数占位符。
func Bind(pool *sql.DB, q string) string {
	if sqlmeta.Info(pool).Dialect != dialect.Postgres {
		return q
	}
	var b strings.Builder
	i := 1
	for {
		pos := strings.IndexByte(q, '?')
		if pos < 0 {
			b.WriteString(q)
			return b.String()
		}
		b.WriteString(q[:pos])
		b.WriteByte('$')
		b.WriteString(strconv.Itoa(i))
		i++
		q = q[pos+1:]
	}
}

func Placeholders(n int) string { return "(" + strings.TrimSuffix(strings.Repeat("?,", n), ",") + ")" }

func WithIDs(args []any, ids []int64) []any {
	for _, id := range ids {
		args = append(args, id)
	}
	return args
}

func trace(ctx context.Context, pool *sql.DB, start time.Time, q string, n int64, err error) {
	elapsed := time.Since(start)
	threshold := sqlmeta.Info(pool).Slow
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) && !errors.Is(err, context.Canceled) {
			logger.Error(ctx, "SQL 执行失败", "sql", q, "rows", n, "elapsed_ms", elapsed.Milliseconds(), "error_type", fmt.Sprintf("%T", err))
		}
	} else if threshold > 0 && elapsed > threshold {
		logger.Warn(ctx, "慢 SQL", "sql", q, "rows", n, "elapsed_ms", elapsed.Milliseconds(), "threshold_ms", threshold.Milliseconds())
	}
}

func Exec(ctx context.Context, pool *sql.DB, q string, args ...any) (n int64, err error) {
	start := time.Now()
	q = Bind(pool, q)
	result, err := tx.Exec(ctx, pool).ExecContext(ctx, q, args...)
	if err == nil {
		n, err = result.RowsAffected()
	}
	trace(ctx, pool, start, q, n, err)
	return n, err
}

func IDs(ctx context.Context, pool *sql.DB, q string, args ...any) ([]int64, error) {
	return Many(ctx, pool, q, func(x *int64) []any { return []any{x} }, args...)
}

// Insert 兼容数据库分配的自增主键。框架正常写入使用已生成的 ID。
func Insert(ctx context.Context, pool *sql.DB, id *int64, q string, args ...any) (int64, error) {
	if *id != 0 || sqlmeta.Info(pool).Dialect != dialect.MySQL {
		return Exec(ctx, pool, q, args...)
	}
	start := time.Now()
	result, err := tx.Exec(ctx, pool).ExecContext(ctx, q, args...)
	var n int64
	if err == nil {
		n, err = result.RowsAffected()
	}
	if err == nil && n == 1 {
		*id, err = result.LastInsertId()
	}
	trace(ctx, pool, start, q, n, err)
	return n, err
}
