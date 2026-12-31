package sqlkit

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/hwwadmin/yomi-boot-infra/database/tx"
)

// Scanner 允许 sql.Row 和 sql.Rows 共用同一个列映射函数。
// 映射函数应在返回前调用一次 Scan，不得保存游标。
type Scanner interface {
	Scan(...any) error
}

// Scalar 读取一列，适用于计数、主键和存在性查询。
func Scalar[T any](row Scanner) (T, error) {
	var value T
	err := row.Scan(&value)
	return value, err
}

// One 按列写入 dest，未找到时保留 sql.ErrNoRows。
func One(ctx context.Context, pool *sql.DB, q string, dest []any, args ...any) error {
	return queryRow(ctx, pool, q, args, func(row Scanner) error { return row.Scan(dest...) })
}

// ScanOne 通过仓储提供的映射函数读取单行。无记录返回 (零值, false, nil)。
func ScanOne[T any](ctx context.Context, pool *sql.DB, scan func(Scanner) (T, error), q string, args ...any) (T, bool, error) {
	var item T
	err := queryRow(ctx, pool, q, args, func(row Scanner) error {
		var err error
		item, err = scan(row)
		return err
	})
	if err != nil {
		var zero T
		if errors.Is(err, sql.ErrNoRows) {
			return zero, false, nil
		}
		return zero, false, err
	}
	return item, true, nil
}

func queryRow(ctx context.Context, pool *sql.DB, q string, args []any, scan func(Scanner) error) error {
	start := time.Now()
	q = Bind(pool, q)
	err := scan(tx.Exec(ctx, pool).QueryRowContext(ctx, q, args...))
	var n int64
	if err == nil {
		n = 1
	}
	trace(ctx, pool, start, q, n, err)
	return err
}

// Many 逐行创建目标值，dest 提供扫描列。空结果保持 nil 切片。
func Many[T any](ctx context.Context, pool *sql.DB, q string, dest func(*T) []any, args ...any) ([]T, error) {
	return queryRows(ctx, pool, q, args, func(row Scanner) (T, error) {
		var item T
		err := row.Scan(dest(&item)...)
		return item, err
	})
}

// ScanMany 逐行映射，空结果返回非 nil 空切片。读行或映射失败不返回部分结果。
func ScanMany[T any](ctx context.Context, pool *sql.DB, scan func(Scanner) (T, error), q string, args ...any) ([]T, error) {
	out, err := queryRows(ctx, pool, q, args, scan)
	if err != nil {
		return nil, err
	}
	if out == nil {
		out = []T{}
	}
	return out, nil
}

func queryRows[T any](ctx context.Context, pool *sql.DB, q string, args []any, scan func(Scanner) (T, error)) (out []T, err error) {
	start := time.Now()
	q = Bind(pool, q)
	defer func() { trace(ctx, pool, start, q, int64(len(out)), err) }()
	rows, err := tx.Exec(ctx, pool).QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}
