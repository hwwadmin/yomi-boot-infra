# yomi-boot-infra

[yomi-boot](https://github.com/hwwadmin/yomi-boot) 的可选扩展。每个扩展由独立的 Go Module 维护，业务应用只引入用到的模块。仓库根目录用 `go.work` 组织本地开发。

## 本地开发

将两个仓库放在同一父目录下，目录名分别为 `yomi-boot` 和 `yomi-boot-infra`。使用 Go 1.26 或更高版本。在本仓库根目录运行下列命令。

```sh
go test ./examples/standard
go test ./redis/... ./distlock/...
make test
```

`make check-modules` 核对模块目录、`go.work`、Makefile 和测试导入。`make check` 额外运行 `vet` 与测试。`make test` 覆盖全部模块，集成测试使用 Docker。`make vet` 检查全部模块。只跑一个组件时也可进入其目录运行 `go test ./...`。根目录不是 Go Module，不能用单个 `go test ./...` 代替全仓测试。

## 按需装配

[Stream 消费者](examples/stream-worker/main.go) 只注册 Redis 客户端和 Stream 订阅插件。[跨组件装配示例](examples/standard/standard.go) 列出所有插件的配合方式，供集成测试和查阅使用。实际应用按需求选择配置段和插件。

例如应用已通过 `boot.New` 得到构建器 `b`，需要 Redis 客户端和常用操作，可以这样装配。

```go
import (
    "github.com/hwwadmin/yomi-boot/app"
    redisplugin "github.com/hwwadmin/yomi-boot-infra/redis/plugin"
)

func registerRedis(b *app.Builder) error {
    if err := b.Section(redisplugin.ConfigSection); err != nil {
        return err
    }
    return b.Use(redisplugin.ClientDefinition(), redisplugin.ServiceDefinition())
}
```

在 YAML 中配置 `redis.enabled: true` 和 `redis.addr`。用 `redis/contract` 中的 `cache.Service` 声明依赖。需要分布式锁时，额外注册 `distlock/plugin` 的 `lockplugin.Definition()`。连接释放由 Redis 客户端负责。

| 用途 | 模块 |
| --- | --- |
| 连接池、事务、SQL 测试工具 | [database](database) |
| 缓存、测试实例、锁和限流 | [redis](redis)、[redistest](redistest)、[distlock](distlock)、[ratelimit](ratelimit) |
| 发布和消费 | [kafka](kafka)、[redisstream](redisstream) |
| 事件契约、收发件箱、Kafka 适配 | [eventapi](eventapi)、[event](event)、[eventkafka](eventkafka) |
| HTTP 请求记录及其消息后端 | [httprecord](httprecord)、[recordkafka](recordkafka)、[recordstream](recordstream) |
| 任务、调度和性能诊断 | [worker](worker)、[roundrobin](roundrobin)、[cronjob](cronjob)、[pprof](pprof) |
| 令牌、验证码、幂等和 ID | [token](token)、[captcha](captcha)、[idempotency](idempotency)、[snowflake](snowflake) |
| 对象存储、编解码与数据类型 | [oss](oss)、[crypto](crypto)、[types](types) |

`internal/publishqueue` 是消息组件共用的队列模块。`examples` 独立承载跨组件装配、用法示例和依赖边界测试。建表脚本与对应功能同模块发布，见[使用指南](docs/guide.md)。

## 依赖边界

仅声明能力时，使用 `redis/contract`、`kafka/contract`、`redisstream/contract`、`token/contract` 和 `oss/contract`。这些包不引入底层服务驱动。只有需要直接操作 Redis 客户端时才使用 `redis.Client` 资源键。限流算法和滑动窗口脚本归 `ratelimit` 管理。

[eventkafka](eventkafka) 负责消息转换，Kafka 的插件装配在 [eventkafka/plugin](eventkafka/plugin)。锁接口位于 `distlock`，Redis 实现位于 `distlock/redislock`。Token 的 Redis 存储和 HTTP 中间件分别在 `token/redisstore` 和 `token/tokenhttp`。跨组件验证集中在 [examples/integration](examples/integration)，见[依赖测试](examples/deps_test.go)。

## 模块发布

当前仓库间依赖使用 `v0.0.0` 表示本地开发版本，`go.work` 将这些版本映射到同级源码。各模块的 `go.mod` 不包含磁盘路径。新机器应先检出两个仓库。尚未发布的组件无法通过公开代理下载。

首次发布先给 Boot 核心选择正式版本，再按依赖顺序发布扩展。发布某个模块前，将该模块依赖的本地占位版本更新为已发布版本，关闭工作区后在模块目录执行 `go mod tidy`、`go test ./...` 和 `go vet ./...`，提交对应的 `go.mod` 和 `go.sum`。Git 标签使用相对于仓库根的模块路径作为前缀，例如 `redis/v1.0.0`。仅修改 Redis 实现时无需重新发布 Boot。

所有前置版本均已发布后，执行 `make check-release`。该目标先核对工作区清单，再逐模块设置 `GOWORK=off`，执行 `go mod tidy -diff`、`go vet ./...` 和 `go test -count=1 ./...`。本地占位版本无法用于这一步。内部模块也需要单独打标签，例如 `internal/publishqueue/v1.0.0`。`examples` 只需通过验证。
