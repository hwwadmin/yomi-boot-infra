package sqlkit

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"

	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
	"github.com/hwwadmin/yomi-boot-infra/database/sqlmeta"
)

const idBatchSize = 500

// AndIDs 在数据库内对完整 ID 集合做过滤，再统一计数、排序和分页。
// column 必须为仓储指定的列名。大集合绑定为单个参数，避免超过占位符上限。IN 和 ANY 都不会因输入重复而放大行数。
func (f *Filter) AndIDs(pool *sql.DB, column string, ids []int64) error {
	if err := ValidateSQLIdentifier(column); err != nil {
		return err
	}
	kind := sqlmeta.Info(pool).Dialect
	switch {
	case len(ids) == 0:
		f.And("1 = 0")
	case len(ids) <= idBatchSize:
		f.And(column+" IN "+Placeholders(len(ids)), WithIDs(nil, ids)...)
	case kind == dialect.Postgres:
		f.And(column+" = ANY(?::bigint[])", ids)
	case kind == dialect.MySQL:
		data, err := json.Marshal(ids)
		if err != nil {
			return err
		}
		f.And(column+` IN (SELECT member_id FROM JSON_TABLE(?, '$[*]' COLUMNS (member_id BIGINT PATH '$')) AS members)`, string(data))
	default:
		return errors.New("sqlkit: 大集合过滤需要 MySQL 或 PostgreSQL")
	}
	return nil
}

// ByIDs 的前缀以 IN 结束，后缀可指定静态排序。先去重再分批，避免同一 ID 跨批重复返回。
// 每批独立排序，结果按批次顺序拼接。
func ByIDs[T any](ctx context.Context, pool *sql.DB, scan func(Scanner) (T, error), prefix, suffix string, ids []int64) ([]T, error) {
	seen := make(map[int64]struct{}, len(ids))
	unique := make([]int64, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			unique = append(unique, id)
		}
	}

	items := make([]T, 0, len(unique))
	for chunk := range slices.Chunk(unique, idBatchSize) {
		query := prefix + " " + Placeholders(len(chunk)) + suffix
		rows, err := ScanMany(ctx, pool, scan, query, WithIDs(nil, chunk)...)
		if err != nil {
			return nil, err
		}
		items = append(items, rows...)
	}
	return items, nil
}
