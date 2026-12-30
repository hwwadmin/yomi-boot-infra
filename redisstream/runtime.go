package redisstream

import "time"

// RuntimeConfig 表示组件运行时默认参数（由 Config 转换）
type RuntimeConfig struct {
	KeyPrefix     string        // KeyPrefix 是 stream key 前缀（与逻辑名直接拼接；非空时宜以 ':' 结尾）
	DefaultMaxLen int64         // DefaultMaxLen 是发布/死信默认近似裁剪长度，0 表示不裁剪
	Block         time.Duration // Block 是 XREADGROUP 默认阻塞时长
	Count         int64         // Count 是单次拉取默认条数
	ClaimMinIdle  time.Duration // ClaimMinIdle 是 PEL 认领默认最小空闲
	ClaimInterval time.Duration // ClaimInterval 是 PEL 回收默认周期
	StopTimeout   time.Duration // StopTimeout 是 Stop/Close 等待消费协程退出的超时
}
