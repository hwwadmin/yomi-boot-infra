# 数据库和运行环境

[返回使用指南](guide.md)

## 需要建哪些表？

只执行所用功能和数据库对应的建表脚本。普通 HTTP 服务和定时任务都可以不建表。

| 使用的功能 | MySQL | PostgreSQL |
| --- | --- | --- |
| 业务幂等（防止重复处理请求） | [t_sys_biz.sql](../idempotency/sql/mysql/t_sys_biz.sql) | [t_sys_biz.sql](../idempotency/sql/pgsql/t_sys_biz.sql) |
| [事件发件箱和收件箱](events.md) | [t_sys_event.sql](../event/sql/mysql/t_sys_event.sql) | [t_sys_event.sql](../event/sql/pgsql/t_sys_event.sql) |

## 选用哪些服务版本？

下表是服务端的建议版本。只部署项目用到的服务。

| 服务 | 建议版本 | Docker 镜像 |
| --- | --- | --- |
| MySQL | 8.4 LTS | `mysql:8.4.11` |
| PostgreSQL | 16.15 | `postgres:16-alpine` |
| Redis | 7.4 | `redis:7.4.11` |
| Kafka | 4.2.2 | `apache/kafka:4.2.2` 或 `confluentinc/cp-kafka:8.2.4` |
| RustFS | 1.0.1 | `rustfs/rustfs:1.0.1` |



## SQL 与事务

从 `db.Conn.DB()` 或 `database.Source.Root` 取得 `*sql.DB`。所有参与同一事务的仓储必须复用同一个指针。`tx.Exec` 返回 `tx.DBTX`，可直接使用 `ExecContext`、`QueryContext` 和 `QueryRowContext`。下面的业务查询使用 MySQL 占位符，PostgreSQL 使用 `$1`、`$2`。

```go
func markPaid(ctx context.Context, pool *sql.DB, runner tx.Runner, id int64) error {
    return runner.Run(ctx, func(ctx context.Context) error {
        _, err := tx.Exec(ctx, pool).ExecContext(ctx,
            "UPDATE orders SET paid = ? WHERE id = ?", true, id)
        return err
    })
}
```

事件和幂等模型的软删除字段 `DeleteTime` 使用 `*time.Time`，`nil` 表示未删除。写入时请提供主键，正式表结构没有自增主键。

必须在事务内执行的写入先调用 `tx.Require(ctx, pool)`。自定义事务执行器仅绑定从这个池开启的 `*sql.Tx`，并自行负责提交或回滚。已有外层事务调用 `ExecuteInTx`。详细约束见[组件使用注意事项](operations.md)。

数据库驱动仍使用 MySQL 驱动和 pgx 的标准库适配器。框架仓储记录执行失败和慢查询，不拼接绑定参数。业务直接调用 `database/sql` 时自行配置查询观测。外部连接池使用幂等结果缓存时，建议用 `NewGuardWithNamespace` 指定每个业务库的稳定名称。

测试用 `dbtest.New(t, dbtest.WithSQLFiles(...))` 创建独立数据库，返回连接池和清理函数。测试表结构由显式 SQL 定义。
