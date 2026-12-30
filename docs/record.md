# HTTP 请求记录

在应用中显式注册服务和中间件，见[标准组合示例](../examples/standard/standard.go)。中间件顺序为 300。需要获取用户信息时传入身份回调，无鉴权时传 nil。

**业务要消费记录**时，从下表选一行填入 `http_record`。`enabled` 控制记录服务，`middleware_enabled` 控制 HTTP 采集，默认跟随 `enabled`。`consumer.enabled` 控制是否在本进程消费远端消息。

| 用途 | `http_record` 配置 | 还需要 |
| --- | --- | --- |
| 采集后在本进程处理 | `{enabled: true, provider: memory}` | 实现 `records.Handler`，内存队列随服务一起运行 |
| 采集后发送到 Kafka | `{enabled: true, provider: kafka}` | 开启 Kafka 发布 |
| 只向 Stream 发布，业务自行写入 | `{enabled: true, middleware_enabled: false, provider: redis_stream}` | 开启 Stream 发布 |
| 独立进程消费 Kafka 记录 | `{provider: kafka, consumer: {enabled: true, group_id: audit}}` | Kafka 订阅、`base.App` 和 `records.Handler` |
| 独立进程消费 Stream 记录 | `{provider: redis_stream, consumer: {enabled: true, group_id: audit}}` | Stream 订阅、`base.App` 和 `records.Handler` |

发布和消费可以分开部署，两端使用相同的记录目标。`consumer` 只包含 `enabled` 和 `group_id`。所选适配器负责解析 `backend`，其他后端的字段会触发配置错误。

| `provider` | `backend` 示例 | 默认行为 |
| --- | --- | --- |
| `memory` | `{queue_size: 1024, workers: 2}` | 使用本地队列 |
| `kafka` | `{topic: audit, max_retry: 0}` | 默认主题为 `yomi.http.record`，失败最多重试 3 次，显式填 0 关闭重试 |
| `redis_stream` | `{stream: audit, stream_start: "$"}` | 默认流名为 `yomi.http.record`，新建消费组从已有记录开始，`"$"` 只接收新记录 |

要关联登录会话，可将 `token/contract` 中的 `tokenapi.SessionIdentity` 传给采集中间件。参见[身份传递测试](../examples/integration/identity_test.go)。

要分别替换采集、发布或消费功能，查找 `http.record`、`httprecord`、`httprecord-consumer`。自己选择插件或接入其他存储时，参考[独立消费和自定义后端示例](../examples/record/remote_test.go)和[记录格式](../httprecord/accesslog/record.go)。
