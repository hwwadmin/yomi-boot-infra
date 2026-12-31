// 数据库方言错误映射
//
// @author zwei

package db

import (
	"database/sql"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
	"github.com/hwwadmin/yomi-boot-infra/database/sqlmeta"
	"github.com/hwwadmin/yomi-boot/errs"
)

// IsDuplicateKey 根据配置的数据库类型判断错误是否为唯一键冲突
func IsDuplicateKey(err error, dbType dialect.DbType) bool {
	switch dbType {
	case dialect.MySQL:
		if mysqlErr, ok := errs.AsType[*mysql.MySQLError](err); ok {
			return mysqlErr.Number == 1062
		}
	case dialect.Postgres:
		if pgErr, ok := errs.AsType[*pgconn.PgError](err); ok {
			return pgErr.Code == "23505"
		}
	}
	return false
}

// IsDuplicateKeyFor 按执行写入的连接池识别唯一键冲突。
func IsDuplicateKeyFor(pool *sql.DB, err error) bool {
	return IsDuplicateKey(err, sqlmeta.Info(pool).Dialect)
}
