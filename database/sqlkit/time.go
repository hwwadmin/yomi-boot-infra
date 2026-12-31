package sqlkit

import (
	"database/sql"
	"time"

	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
	"github.com/hwwadmin/yomi-boot-infra/database/sqlmeta"
)

// NowUTC 按调用方的列精度截断当前 UTC 时间，方便写入后原值回填。
// 精度为 0 或方言未知时保留原精度。
func NowUTC(pool *sql.DB, mysqlPrecision, postgresPrecision time.Duration) time.Time {
	now := time.Now().UTC()
	switch sqlmeta.Info(pool).Dialect {
	case dialect.MySQL:
		return now.Truncate(mysqlPrecision)
	case dialect.Postgres:
		return now.Truncate(postgresPrecision)
	default:
		return now
	}
}
