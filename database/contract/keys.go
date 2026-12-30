package database

import (
	"database/sql"

	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
	"github.com/hwwadmin/yomi-boot-infra/database/tx"
	"github.com/hwwadmin/yomi-boot/plugin"
)

// Source 只暴露查询事务所需的根和方言，连接池生命周期归提供者。
type Source struct {
	Root    *sql.DB
	Dialect dialect.DbType
}

var (
	Primary = plugin.Define[Source]("db.primary")
	Tx      = plugin.Define[tx.Executor]("tx.primary")
)
