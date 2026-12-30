package dbplugin

import (
	"context"
	"fmt"

	database "github.com/hwwadmin/yomi-boot-infra/database/contract"
	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
	"github.com/hwwadmin/yomi-boot-infra/database/sqlmeta"
	"github.com/hwwadmin/yomi-boot-infra/database/tx"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const TxName = "tx"

func TxDefinition() plugin.Definition {
	return plugin.Configured(TxName, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.EnabledOrDefault() {
			return plugin.Disabled(SectionKey + ".enabled=false")
		}
		return LocalTx()
	}).ActivatedBy()
}

// LocalTx 为自定义数据源创建本地事务执行器。数据源所有者负责管理连接池。
func LocalTx() plugin.Spec {
	return plugin.Value(database.Tx, []capability.Port{database.Primary.Port()}, func(_ context.Context, s plugin.Scope) (tx.Executor, error) {
		src := plugin.MustGet(s, database.Primary)
		root := src.Root
		if root == nil {
			return nil, fmt.Errorf("tx: invalid database root")
		}
		if (src.Dialect != dialect.MySQL && src.Dialect != dialect.Postgres) || string(sqlmeta.Info(root).Dialect) != string(src.Dialect) {
			return nil, fmt.Errorf("tx: declared dialect %q does not match supported source %q", src.Dialect, string(sqlmeta.Info(root).Dialect))
		}
		return tx.NewLocalRunner(root), nil
	}, nil)
}
