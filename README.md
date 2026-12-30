# yomi-boot-infra

yomi-boot-infra 是 [yomi-boot](https://github.com/hwwadmin/yomi-boot) 的 Go 组件库，提供数据库连接、登录验证、消息收发、定时任务等常用功能。每个组件都是独立的 Go 模块，项目用到哪个就引入哪个。

## 组件列表

| 组件 | 作用 |
| --- | --- |
| [standard](standard) | 通过 Go 构造函数创建 SQL、Redis、锁、限流、雪花 ID、令牌与 HTTP 监听器。 |
| [database](database) | 管理数据库连接和事务，让多次写入一起成功或一起回滚。 |
| [redis](redis) | 连接 Redis，读写缓存、计数器等数据。 |
| [oss](oss) | 上传、下载和管理文件，支持阿里云 OSS、AWS S3 和 RustFS。 |
| [token](token) | 签发、校验和撤销登录令牌，管理用户的登录状态。 |
| [captcha](captcha) | 生成图形验证码，并校验用户输入。 |
| [ratelimit](ratelimit) | 限制一段时间内的请求次数，例如限制验证码的发送频率。 |
| [idempotency](idempotency) | 识别重复请求，避免用户连续点击时重复创建订单。 |
| [distlock](distlock) | 让多个服务实例协商谁先执行，避免同时操作同一份资源。 |
| [snowflake](snowflake) | 为订单、用户等生成唯一的数字 ID。 |
| [kafka](kafka) | 通过 Kafka 发送和接收消息。 |
| [redisstream](redisstream) | 通过 Redis Stream 收发消息，让多个消费者分工处理。 |
| [eventapi](eventapi) | 统一业务事件的消息格式和收发接口。 |
| [event](event) | 把待发事件与业务数据一起保存，发送失败时重试，接收时去重。 |
| [eventkafka](eventkafka) | 用 Kafka 传递业务事件，并根据处理结果确认消息。 |
| [worker](worker) | 让后台任务排队执行，控制同时运行的任务数量。 |
| [cronjob](cronjob) | 在指定时间执行任务，例如每天凌晨生成报表。 |
| [roundrobin](roundrobin) | 协调多个服务实例按间隔轮询，例如每隔几秒检查待处理任务。 |
| [httprecord](httprecord) | 记录 HTTP 请求的路径、响应状态和耗时。 |
| [recordkafka](recordkafka) | 通过 Kafka 收发 HTTP 访问记录，供后台集中处理。 |
| [recordstream](recordstream) | 通过 Redis Stream 收发 HTTP 访问记录，供后台集中处理。 |
| [pprof](pprof) | 分析 Go 程序的 CPU 和内存占用，排查性能问题。 |
| [redistest](redistest) | 测试时启动 Redis 容器，给每个测试用例分配独立的数据库。 |
| [crypto](crypto) | 提供密码校验、数据加解密和数字签名等工具。 |
| [types](types) | 提供时间戳转换、指针处理和邮箱、手机号格式校验等工具。 |

[使用指南](docs/guide.md) · [代码示例](examples) · [开发与发布](docs/development.md)

## 开源声明

本项目采用 [Apache License 2.0](LICENSE) 开源。

Copyright 2026 zwei
