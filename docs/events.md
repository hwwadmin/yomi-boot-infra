# 让业务数据和事件一起提交

[返回使用指南](guide.md)

假设创建订单后要通知仓库发货。如果订单已经写进数据库，发送通知时进程却退出了，通知就可能丢失。可以先把订单和待发事件放在同一个数据库事务里，等事务提交后再由后台任务发送。

只需要普通的 Kafka 或 Redis Stream 收发时，直接看[后台任务和消息消费](workers.md)。

## 一条订单消息怎么走？

1. **写入发件箱（Outbox）**。订单服务在业务事务中调用 `Publisher.PublishInTx`。订单和待发事件要么一起提交，要么一起回滚。
2. **发送并等待确认**。后台任务读取待发记录。消息服务确认收到后，任务把记录标为已发送。
3. **用收件箱（Inbox）去重**。仓库服务用事件 ID 判断消息是否已处理。去重记录和业务修改在同一个事务中提交。

消息服务可能已收到事件，但发送进程没来得及更新数据库。恢复后同一事件可能再发一次，所以消费方要按事件 ID 去重。

## 每个进程要开哪些功能？

先执行[事件建表脚本](config.md#需要建哪些表)。操作同一个发件箱或收件箱的进程要连接同一数据库，并使用相同的 `event.service_name`。留空时使用 `app.name`。

| 进程要做的事 | 设为 `true` 的开关 | 启动时调用 |
| --- | --- | --- |
| 随订单写入待发事件 | `event.publisher_enabled` | `event.NewOutboxPublisher` |
| 读取并发送待发事件 | `event.outbox_dispatch_enabled` | `event.NewScheduler` |
| 消费、去重并执行业务 | `event.receiver_enabled` | `event.NewInboxReceiver` |
| 重发或清理收件箱记录 | `event.inbox_scheduler_enabled` | `event.NewScheduler` |

这四个开关默认都关闭。下面是订单 API 和投递进程各自的配置片段，分别放进各自的 YAML。两个进程也可以合并，在同一个 `event` 段打开两个开关。

**订单 API** 只写数据库。发布端只依赖数据库和 ID 生成器。调用 `PublishInTx` 时，业务方仍须传入绑定同一数据库的事务上下文。

```yaml
event:
  service_name: orders
  publisher_enabled: true
```

**投递进程** 需要数据库、事务执行器、ID 生成器、分布式锁和支持发送确认的消息服务。以下片段使用 Kafka，另需配置数据库、锁和 Kafka 地址。

```yaml
event:
  service_name: orders
  outbox_dispatch_enabled: true
kafka:
  publisher_enabled: true
  required_acks: -1
```

Kafka 的 `required_acks` 可以用默认值 `-1` 或 `1`。设为 `0` 只能普通发送。异步消息进入本地队列后，还要等消息服务确认，才能把事件标为已发送。

## 收到消息后怎样处理失败？

可靠接收端需要数据库、事务执行器、ID 生成器、Redis 和分布式锁。Kafka 订阅用 `eventkafka.Wrap(receiver, handler)` 包装处理函数。只有 `wire.Ack` 和 `wire.Drop` 允许提交消费进度。重试同一次投递时保留原位点，重新发送会产生新位点。

多次失败后暂存的消息叫死信。开启收件箱调度后，用 `event.inbox_replay` 选择处理方式。

| 值 | 行为 |
| --- | --- |
| `auto`（默认） | 有发送通道时要求支持确认。没有通道时保留死信。如果也没有投递或清理工作，跳过调度器 |
| `required` | 必须开启收件箱调度并提供支持确认的发送通道 |
| `off` | 关闭收件箱重发。保留收件箱调度时，还要打开 `inbox_cleanup_enabled` |

[启动示例](../examples/standard/standard.go) 用 `cfg := c.SchedulerConfig(s.Kafka != nil)` 确定实际工作。没有可用发送端时，`auto` 只关闭重放。`cfg.AnyEnabled()` 为假就直接返回，无需为调度器打开数据库或锁。需要发送时，把实际传输对象赋给 `event.Deps.Transport`，再调用 `event.NewScheduler` 和 `eventsetup.Schedule`。发件箱投递和 `required` 重放都要求发送确认。

只清理收件箱时，开启 `inbox_scheduler_enabled` 和 `inbox_cleanup_enabled`，设置 `inbox_replay: "off"`。显式指定 `service_name` 后，只需提供数据库和锁工厂。独立重投死信时还需要支持确认的发送通道。

普通消息可以直接使用 [normal.NewReceiver](../event/normal/receiver.go) 和 `wire.Delivery`，不启用收件箱。处理函数失败时会记录错误并确认消息，适用于允许丢失或重复的业务。

发件箱清理另用 `outbox_cleanup_enabled`，须同时开启发件箱投递。事务绑定、重试计数和保留规则见[组件使用注意事项](operations.md)。

## 用其他消息服务投递

调度器通过 [wire.Transport](../eventapi/wire/transport.go) 发送事件。自定义实现要让 `WaitsForAck()` 返回真。`wire.SendConfirmed` 会在发送前检查，缺少确认能力时返回 `wire.ErrAckRequired`。

- 使用 Kafka 时，传入 `eventkafka.Transport{Sender: sender}`。[默认适配器](../eventkafka/transport.go)将事件编码成 JSON，用 `EventID` 作分区键。
- 使用其他通道时，把自己的 `wire.Transport` 赋给 `event.Deps.Transport`。普通 Kafka 发送端可独立使用。见[传输测试](../examples/standard/event_transport_test.go)和[重发示例](../examples/standard/replay_test.go)。
