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

从 `db.Conn.DB()` 或 `database.Source.Root` 取得 `*sql.DB`。所有参与同一事务的仓储必须复用同一个指针。`tx.Exec` 返回 `tx.DBTX`，可直接使用 `ExecContext`、`QueryContext` 和 `QueryRowContext`。下面的仓储使用 [database/sqlkit](../database/sqlkit)。固定 SQL 模板中的 `?` 全部表示参数，框架按连接池选择事务，并将 PostgreSQL 占位符转换为 `$1`、`$2`。

```go
func markPaid(ctx context.Context, pool *sql.DB, runner tx.Runner, id int64) error {
    return runner.Run(ctx, func(ctx context.Context) error {
        _, err := sqlkit.Exec(ctx, pool,
            "UPDATE orders SET paid = ? WHERE id = ?", true, id)
        return err
    })
}
```

事件和幂等模型的软删除字段 `DeleteTime` 使用 `*time.Time`，`nil` 表示未删除。写入时请提供主键，正式表结构没有自增主键。

必须在事务内执行的写入先调用 `tx.Require(ctx, pool)`。自定义事务执行器仅绑定从这个池开启的 `*sql.Tx`，并自行负责提交或回滚。已有外层事务调用 `ExecuteInTx`。详细约束见[组件使用注意事项](operations.md)。

数据库驱动仍使用 MySQL 驱动和 pgx 的标准库适配器。框架仓储记录执行失败和慢查询，不拼接绑定参数。业务直接调用 `database/sql` 时自行配置查询观测。外部连接池使用幂等结果缓存时，建议用 `NewGuardWithNamespace` 指定每个业务库的稳定名称。

### 查询、分页与双库测试

`sqlkit.ScanOne` 和 `ScanMany` 复用同一个 `func(sqlkit.Scanner) (T, error)`。映射函数调用一次 `Scan`，再做字段转换。单行未命中返回 `found=false`，多行未命中返回空切片。已有的 `One` 和 `Many` 仍接受扫描目标。请求取消和单行未命中不会产生 SQL 错误日志。

`PageByID` 适用于主键为 `id` 的单表。仓储决定软删除条件、排序和每页上限。表名、列名、条件模板和排序必须来自仓储代码，外部输入只作为绑定值。页码和每页条数必须为正数。

```go
var filter sqlkit.Filter
filter.And("active = ?", true)
filter.AndLike("name LIKE ?", keyword)
ids, total, err := sqlkit.PageByID(ctx, pool, sqlkit.Scalar[int64],
    "id", "products", filter, page, size, sqlkit.OrderDesc("id"))
```

带别名或连接查询用 `Page`，传入固定的 `FROM ... WHERE ...` 片段。需要对整个 ID 集合统一计数、排序和分页时，用 `filter.AndIDs(pool, "owner_id", ids)` 并检查错误。只需批量读取时用 `ByIDs`，它先去重再分批，各批独立排序。`NowUTC` 按调用方提供的 MySQL 和 PostgreSQL 列精度截断时间。唯一键冲突用 `db.IsDuplicateKeyFor(pool, err)` 判断。

单独测试 MySQL 时，`dbtest.New(t, dbtest.WithSQLFiles(...))` 返回连接池和清理函数。双库测试用 `dbtest.Run`，每个子测试执行指定脚本并自动清理独立数据库。传入 `dbtest.SchemaFiles{}` 可从空库开始。

```go
files := dbtest.SchemaFiles{MySQL: "testdata/mysql.sql", Postgres: "testdata/pgsql.sql"}
dbtest.Run(t, files, func(t *testing.T, pool *sql.DB) {
    // 在这里运行两种数据库共用的仓储断言。
})
```
