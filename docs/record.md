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

发布和消费可以分开部署，两端使用相同的 `kafka_topic` 或 `stream`。Stream 新消费组默认读取已有记录，只想读新记录时设置 `consumer.stream_start: "$"`。

要分别替换采集、发布或消费功能，查找 `http.record`、`httprecord`、`httprecord-consumer`。自己选择插件或接入其他存储时，参考[独立消费和自定义后端示例](../examples/record/remote_test.go)和[记录格式](../httprecord/accesslog/record.go)。
