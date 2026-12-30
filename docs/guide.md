# 扩展使用指南

[返回项目首页](../README.md)

| 需求 | 说明 |
| --- | --- |
| 准备数据库、选择运行环境 | [建表脚本、SQL 与事务](config.md) |
| 消费 Kafka 和 Redis Stream | [后台任务](workers.md) |
| 在事务中写发件箱、处理投递确认 | [可靠事件](events.md) |
| 记录并消费 HTTP 请求 | [请求记录](record.md) |
| 核对幂等、持锁和关闭流程 | [运行注意事项](operations.md) |

应用同时使用雪花 ID 时，每个在线实例需要唯一的 `snowflake.worker_id`。`standard.NewListener` 在 `web.Routing.AnonymousPaths` 为 `nil` 时采用令牌配置中的免验证路径。显式传入切片可覆盖该配置。
