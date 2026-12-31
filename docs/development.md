# 开发与发布

[返回项目首页](../README.md) · [使用指南](guide.md)

## 本地开发

使用 Go 1.26 或更高版本。只需检出 `yomi-boot-infra`，Go 会按各模块的 `go.mod` 下载 `yomi-boot`。在本仓库根目录运行下列命令。

```sh
go test ./examples/standard
go test ./redis/... ./distlock/...
make test
```

`make check-modules` 核对模块目录、`go.work`、Makefile 和测试导入。`make check` 额外运行 `vet` 与测试。`make test` 覆盖全部模块，集成测试使用 Docker。`make vet` 检查全部模块。只跑一个组件时也可进入其目录运行 `go test ./...`。根目录不是 Go Module，不能用单个 `go test ./...` 代替全仓测试。

## 按需构造组件

本地开发可参考[标准 HTTP 示例的 dev.yml](../examples/standard/config/dev.yml)。其中 `http.host` 设为 `127.0.0.1`，服务只在本机 IPv4 回环地址上监听。业务项目省略该字段时，仍按原来的 `:端口` 方式监听。

常规 HTTP 服务可以用 [standard.Config](../standard/standard.go) 加载基础设施配置，在应用启动函数中调用 `standard.Open(ctx, r, cfg)`。把返回值中的具体字段传给业务构造函数。通过 [standard.NewListener](../standard/http.go) 组合路由和中间件，最后用 `web.Serve` 托管监听器。`web.Routing.AnonymousPaths` 为 `nil` 时沿用令牌配置，空切片会清空免验证清单。

[跨组件示例](../examples/standard/standard.go) 演示了事件、消息、对象存储等可选功能。只运行 [Stream 消费者](../examples/stream-worker/main.go) 时，应用可以直接打开 Redis 和订阅端。

例如，`cfg` 为 `redissetup.BootConfig`，服务只使用缓存和分布式锁时，可以共用一个 Redis 连接池。

```go
client, err := redissetup.Open(ctx, r, cfg.Config)
if err != nil {
    return err
}
commands := redis.NewRedisHelper(client, redis.WithCommandTimeout(cfg.CommandTimeout()))
locks, err := redislock.NewFactory(client)
if err != nil {
    return err
}
worker := newWorker(commands, locks)
r.Manage("orders", app.Hooks{Entry: true, Start: worker.Start})
```

[redissetup.Open](../redis/setup/open.go) 已托管连接池。任务只接收实际使用的对象，运行时会等任务退出后再按登记逆序关闭连接。若消费端存在不可立即取消的阻塞读取，在启动时用 `r.ValidateIntakeBlock` 校验时长。

`internal/publishqueue` 是消息组件共用的队列模块。`examples` 独立承载跨组件装配、用法示例和依赖边界测试。建表脚本与对应功能同模块发布，见[使用指南](guide.md)。

## 依赖边界

仅声明能力时，使用 `redis/contract`、`kafka/contract`、`redisstream/contract`、`token/contract` 和 `oss/contract`。这些包不引入底层服务驱动。需要底层客户端时直接传递 `redissetup.Open` 返回的 `*redis.Client`。限流算法和滑动窗口脚本归 `ratelimit` 管理。

[eventkafka](../eventkafka) 负责消息转换，事件发送端显式构造 `eventkafka.Transport{Sender: sender}`。锁接口位于 `distlock`，Redis 实现位于 `distlock/redislock`。Token 的 Redis 存储和 HTTP 中间件分别在 `token/redisstore` 和 `token/tokenhttp`。跨组件验证集中在 [examples/integration](../examples/integration)，见[依赖测试](../examples/deps_test.go)。

## 模块发布

依赖 Boot 的模块统一使用已发布的 `github.com/hwwadmin/yomi-boot v1.0.4-rc.2`。升级时同步更新这些模块的 `go.mod` 和 `go.sum`。`make check-modules` 会检查 Boot 的实际解析结果，拒绝工作区覆盖。

`go.work` 只登记 Infra 仓库内的模块，便于同时开发。每个模块的 `go.mod` 都声明依赖的具体版本，关闭工作区后也能独立构建。接入方可以按需执行 `go get github.com/hwwadmin/yomi-boot-infra/standard@v1.0.0-rc.2`。

按依赖顺序发布扩展。发布某个模块前，先确认前置依赖的版本，关闭工作区后在模块目录执行 `go mod tidy`、`go test ./...` 和 `go vet ./...`，提交对应的 `go.mod` 和 `go.sum`。Git 标签使用相对于仓库根的模块路径作为前缀，例如 `redis/v1.0.0-rc.2`。仓库根标签只标记源码快照，Go 解析子模块时使用带目录前缀的标签。

所有前置版本均已发布后，执行 `make check-release`。该目标先核对工作区清单，再逐模块设置 `GOWORK=off`，执行 `go mod tidy -diff`、`go vet ./...` 和 `go test -count=1 ./...`。内部模块也需要单独打标签，例如 `internal/publishqueue/v1.0.0-rc.2`。`examples` 只需通过验证。
