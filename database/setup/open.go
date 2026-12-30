package dbsetup

import (
	"context"
	"fmt"

	db "github.com/hwwadmin/yomi-boot-infra/database"
	database "github.com/hwwadmin/yomi-boot-infra/database/contract"
	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
	"github.com/hwwadmin/yomi-boot-infra/database/sqlmeta"
	"github.com/hwwadmin/yomi-boot-infra/database/tx"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/metrics/meter"
)

// Open 连接并检查数据库，登记连接池的关闭回调和等待指标。
func Open(ctx context.Context, r *app.Runtime, cfg db.Config) (database.Source, error) {
	conn, err := db.Open(ctx, cfg)
	if err != nil {
		return database.Source{}, err
	}
	pool := conn.DB()
	r.Manage("db", app.Hooks{Close: func(context.Context) error { return conn.Close() }})
	if m := meter.From(ctx); m != nil {
		m.Observe("db_pool_wait_total", func() meter.Sample { return meter.Sample{Value: float64(pool.Stats().WaitCount), Counter: true} })
		m.Observe("db_pool_wait_seconds_total", func() meter.Sample { return meter.Sample{Value: pool.Stats().WaitDuration.Seconds(), Counter: true} })
	}

	return database.Source{Root: pool, Dialect: conn.Type()}, nil
}

// LocalTx 借用调用方的连接池，拒绝与数据库实际方言不一致的数据源。
func LocalTx(src database.Source) (tx.Executor, error) {
	root := src.Root
	if root == nil {
		return nil, fmt.Errorf("tx: invalid database root")
	}
	if (src.Dialect != dialect.MySQL && src.Dialect != dialect.Postgres) || string(sqlmeta.Info(root).Dialect) != string(src.Dialect) {
		return nil, fmt.Errorf("tx: declared dialect %q does not match supported source %q", src.Dialect, string(sqlmeta.Info(root).Dialect))
	}
	return tx.NewLocalRunner(root), nil
}
