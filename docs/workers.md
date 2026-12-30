# 后台任务和消息消费

[返回使用指南](guide.md)

## 只接收消息，需要打开哪些开关？

| 消息服务 | 只接收 | 只发送 |
| --- | --- | --- |
| Redis Stream | `redis_stream.consumer_enabled` | `redis_stream.publisher_enabled` |
| Kafka | `kafka.consumer_enabled` | `kafka.publisher_enabled` |

把需要的开关设成 `true`，并配置对应的连接。接收和发送可以同时开启。开启订阅后，还要注册具体的处理函数。单独开启客户端不会自动处理订单。

以 [Stream 消费者](../examples/stream-worker/main.go)为例，`orders` 任务只需要 Redis 客户端和 Stream 订阅端。把 `GroupConfig` 中的流名和组名改成自己的，给同组的每个实例设置不同的 `Consumer`。业务成功后再返回 `redisstream.HandleAck`。

### 用测试消息确认接入

请选择专用的 Redis 测试库。示例会消费并确认 `demo:orders` 中已有的消息。[示例配置](../examples/stream-worker/config.yml)默认连接 `127.0.0.1:6379` 的 0 号库，可通过 `YOMI_REDIS_ADDR` 和 `YOMI_REDIS_DB` 修改。

在仓库根目录执行 `go run ./examples/stream-worker`。再用连接到同一个库的 Redis 客户端执行下面两条命令，看到消费者打印消息 ID 后再执行第二条。

```text
XADD demo:orders * payload hello
XPENDING demo:orders order-workers
```

如果测试流里只有这条消息，确认后待处理数量应为 0。消息正文仍留在流里。业务要能处理重复投递，详见[消息保留与可靠投递](operations.md#消息保留与可靠投递)。

## 服务停机时，怎样把手头的任务做完？

使用内置订阅时，框架负责停止拉取和等待确认。自行编写循环时，看[任务示例](https://github.com/hwwadmin/yomi-boot/blob/master/examples/worker/main.go)中的两个上下文。

- `w.Intake` 控制是否继续领新任务。等锁、重试或等下一轮时要响应它的取消。拉取时传入 `w.Intake`，取消后退出循环。
- `w.Active` 传给已经开始的业务。拿到消息后先调用 `done, ok := w.Admit()`。如果 `ok` 为假，退出并保留未确认的消息。否则在处理和确认结束后调用 `done()`。每轮及时释放，避免在长循环里堆积 `defer`。

停机时，已准入的工作可以继续处理和确认，直到排空阶段结束。尚未准入的消息不提交 Kafka 位点，也不向 Redis Stream 发送确认，留待后续处理。

## Redis 读取超时怎么设？

自带的 Redis 客户端已经启用 `ContextTimeoutEnabled`。如果借用项目自己的 go-redis 客户端，托管订阅要求设置 `ContextTimeoutEnabled: true`。

显式设置的 `redis_stream.block_ms` 要短于 停机总时限的四分之三。例如默认停机时限为 20 秒，关闭连接预留 5 秒，`block_ms` 要小于 15000。框架还会按下一次认领时间和 `w.MaxIntakeBlock` 缩短等待。具体计算见[读取逻辑](../redisstream/consumer.go)。
