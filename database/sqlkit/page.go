package sqlkit

import (
	"context"
	"database/sql"
	"strings"

	"github.com/hwwadmin/yomi-boot/errs"
)

// Page 的 from 为仓储固定的 FROM ... WHERE ... 片段，不含占位符。
// 统计和取数使用同一组筛选条件，页码从 1 开始。页大小和排序列由调用方指定。
func Page[T any](ctx context.Context, pool *sql.DB, scan func(Scanner) (T, error), columns, from string, filter Filter, page, size int, orders ...OrderClause) ([]T, int64, error) {
	return pageQuery(ctx, pool, scan, pageSource{columns: columns, from: from}, filter, page, size, orders)
}

// PageByID 用于以 id 为主键的单表，软删除等条件由调用方通过 filter 指定。
// 有跳过行时只对 ID 分页，随后在同一条语句内读取本页列，避免逐行回表读取已跳过的数据。
func PageByID[T any](ctx context.Context, pool *sql.DB, scan func(Scanner) (T, error), columns, table string, filter Filter, page, size int, orders ...OrderClause) ([]T, int64, error) {
	if err := ValidateSQLIdentifier(table); err != nil {
		return nil, 0, err
	}
	from := "FROM " + table
	return pageQuery(ctx, pool, scan, pageSource{columns: columns, from: from, table: table}, filter, page, size, orders)
}

type pageSource struct {
	columns string
	from    string
	table   string // 仅单表延迟回表时指定
}

func pageQuery[T any](ctx context.Context, pool *sql.DB, scan func(Scanner) (T, error), src pageSource, filter Filter, page, size int, orders []OrderClause) ([]T, int64, error) {
	if page < 1 || size < 1 {
		return nil, 0, errs.New("页码和每页条数必须为正数")
	}
	order, err := orderBy(orders)
	if err != nil {
		return nil, 0, err
	}
	base := " " + src.from
	if filter.condition != "" {
		if src.table != "" {
			base += " WHERE "
		} else {
			base += " AND "
		}
		base += filter.condition
	}
	args := filter.queryArgs(pool)
	total, _, err := ScanOne(ctx, pool, Scalar[int64], "SELECT COUNT(*)"+base, args...)
	if err != nil {
		return nil, 0, errs.Wrap(err, "分页统计失败")
	}
	offset, limit, ok := pageWindow(page, size, total)
	if !ok {
		return []T{}, total, nil
	}
	query := src.selectSQL(base, order, offset)
	items, err := ScanMany(ctx, pool, scan, query, append(args, limit, offset)...)
	if err != nil {
		return nil, 0, errs.Wrap(err, "分页查询失败")
	}
	return items, total, nil
}

func pageWindow(page, size int, total int64) (offset int64, limit int, ok bool) {
	// 先比较页码再乘，避免超大页码的 OFFSET 溢出。
	if page < 1 || size < 1 || total <= 0 || int64(page-1) > (total-1)/int64(size) {
		return 0, 0, false
	}
	return int64(page-1) * int64(size), size, true
}

func (src pageSource) selectSQL(base, order string, offset int64) string {
	window := base + order + " LIMIT ? OFFSET ?"
	if src.table == "" || offset == 0 {
		return "SELECT " + src.columns + window
	}
	// USING 合并两侧 id，外层重新排序，时间相同时仍按 id 稳定翻页。
	return "SELECT " + src.columns + " FROM " + src.table + " JOIN (SELECT id" + window + ") AS page_ids USING (id)" + order
}

func orderBy(orders []OrderClause) (string, error) {
	if len(orders) == 0 {
		return "", errs.New("分页必须指定排序字段")
	}
	parts := make([]string, len(orders))
	for i, order := range orders {
		if err := order.validate(); err != nil {
			return "", errs.Wrap(err, "非法排序字段")
		}
		direction := " ASC"
		if order.Desc {
			direction = " DESC"
		}
		parts[i] = order.Column + direction
	}
	return " ORDER BY " + strings.Join(parts, ", "), nil
}
