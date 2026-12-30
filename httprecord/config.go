// Package httprecord 提供 HTTP 访问记录采集配置
//
// @author zwei
package httprecord

import (
	"strings"

	"github.com/hwwadmin/yomi-boot/errs"
)

// HTTP 访问记录默认值
const (
	// 与 httpguard 的默认请求体上限一致：未配置时也有绝对上限，不允许整包读入
	defaultHTTPRecordMaxRequestBodySize  = 1 << 20
	defaultHTTPRecordMaxResponseBodySize = 1 << 20

	defaultMemoryQueueSize = 1024
	defaultMemoryWorkers   = 2
)

const ProviderMemory = "memory"

// ConsumerConfig 表示 HTTP 访问记录消费者配置（Kafka / Redis Stream 共用 group_id）
type ConsumerConfig struct {
	Enabled *bool  `mapstructure:"enabled"`  // Enabled 是否在本进程消费：kafka / redis_stream 生效，未配置默认 false；memory 恒消费
	GroupID string `mapstructure:"group_id"` // GroupID 是消费组标识（kafka / redis_stream）；未配置时按 app.name + "-httprecord" 派生
}

// EnabledOrDefault 返回是否启用消费者，未配置默认 false；memory provider 恒消费，不受该开关影响
func (c ConsumerConfig) EnabledOrDefault() bool {
	return c.Enabled != nil && *c.Enabled
}

// MemoryConfig 表示进程内内存队列配置（provider=memory 时生效）
type MemoryConfig struct {
	QueueSize int `mapstructure:"queue_size"` // QueueSize 是内存队列缓冲容量
	Workers   int `mapstructure:"workers"`    // Workers 是内存消费协程数（provider=memory 时生效）
}

// Config 表示 HTTP 访问记录采集配置
type Config struct {
	MiddlewareEnabled bool // MiddlewareEnabled 控制采集中间件是否执行；由 http_record.middleware_enabled 控制

	SkipPaths           []string // SkipPaths 是不进行记录采集的接口路径列表
	MaxRequestBodySize  *int     // MaxRequestBodySize 是请求体记录最大字节数；nil 默认 1MB，必须为正数
	MaxResponseBodySize *int     // MaxResponseBodySize 是响应体记录最大字节数；nil 默认 1MB，必须为正数
	RecordRequestBody   bool     // RecordRequestBody 是否记录请求体
	RecordResponseBody  bool     // RecordResponseBody 是否记录响应体
	MaskSensitive       bool     // MaskSensitive 是否用注入的脱敏服务处理记录内容；false 时不调用脱敏组件（组件内聚判定）
}

// Validate 校验采集参数。队列与订阅选项由选中的后端校验。
func (c Config) Validate() error {
	for _, skipPath := range c.SkipPaths {
		if skipPath != strings.TrimSpace(skipPath) {
			return errs.New("skip_paths 不能含首尾空格")
		}
	}
	if c.MaxRequestBodySize != nil && *c.MaxRequestBodySize <= 0 {
		return errs.New("max_request_body_size 必须大于 0")
	}
	if c.MaxResponseBodySize != nil && *c.MaxResponseBodySize <= 0 {
		return errs.New("max_response_body_size 必须大于 0")
	}
	return nil
}

// Validate 校验进程内队列，仅在启用内存服务时调用。
func (c MemoryConfig) Validate() error {
	if c.QueueSize < 0 {
		return errs.New("memory.queue_size 不能小于 0")
	}
	if c.Workers < 0 {
		return errs.New("memory.workers 不能小于 0")
	}
	return nil
}

// QueueSizeOrDefault 返回内存队列缓冲容量
func (c MemoryConfig) QueueSizeOrDefault() int {
	if c.QueueSize <= 0 {
		return defaultMemoryQueueSize
	}
	return c.QueueSize
}

// WorkersOrDefault 返回内存消费协程数
func (c MemoryConfig) WorkersOrDefault() int {
	if c.Workers <= 0 {
		return defaultMemoryWorkers
	}
	return c.Workers
}

// MaxRequestBodySizeOrDefault 返回请求体记录最大字节数；未配置或非正数时用默认 1MB
func (c Config) MaxRequestBodySizeOrDefault() int {
	return resolveBodySizeLimit(c.MaxRequestBodySize, defaultHTTPRecordMaxRequestBodySize)
}

// MaxResponseBodySizeOrDefault 返回响应体记录最大字节数；未配置或非正数时用默认 1MB
func (c Config) MaxResponseBodySizeOrDefault() int {
	return resolveBodySizeLimit(c.MaxResponseBodySize, defaultHTTPRecordMaxResponseBodySize)
}

// resolveBodySizeLimit 将接入方配置解析为采集上限：nil 或非正数用默认值，正数原样使用
func resolveBodySizeLimit(configured *int, defaultSize int) int {
	if configured == nil || *configured <= 0 {
		return defaultSize
	}
	return *configured
}
