package httprecordplugin

import (
	"strings"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
	records "github.com/hwwadmin/yomi-boot-infra/httprecord/contract"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/config"
	"github.com/hwwadmin/yomi-boot/errs"
	"github.com/hwwadmin/yomi-boot/plugin"
)

// SectionKey YAML 根 key
const SectionKey = "http_record"

// BootConfig 表示 http_record 配置段的 YAML 绑定
type BootConfig struct {
	Enabled             bool                      `mapstructure:"enabled"`                // 当前进程提供记录服务
	MiddlewareEnabled   *bool                     `mapstructure:"middleware_enabled"`     // 标准 HTTP 预设默认跟随 enabled
	Provider            string                    `mapstructure:"provider"`               // Provider 是已注册的后端名称，默认为 memory
	Backend             map[string]any            `mapstructure:"backend"`                // 由选定的后端按自己的配置类型解析。
	SkipPaths           []string                  `mapstructure:"skip_paths"`             // SkipPaths 是不进行记录采集的接口路径列表
	MaxRequestBodySize  *int                      `mapstructure:"max_request_body_size"`  // MaxRequestBodySize 是请求体记录最大字节数；nil 默认 1MB，必须为正数
	MaxResponseBodySize *int                      `mapstructure:"max_response_body_size"` // MaxResponseBodySize 是响应体记录最大字节数；nil 默认 1MB，必须为正数
	RecordRequestBody   bool                      `mapstructure:"record_request_body"`    // RecordRequestBody 是否记录请求体
	RecordResponseBody  bool                      `mapstructure:"record_response_body"`   // RecordResponseBody 是否记录响应体
	MaskSensitive       *bool                     `mapstructure:"mask_sensitive"`         // MaskSensitive 记录内容是否经统一脱敏服务；nil 默认 true，规则见 masking 段
	Consumer            httprecord.ConsumerConfig `mapstructure:"consumer"`               // Consumer 是消费者配置（kafka / redis_stream 生效）
}

// CollectHTTP 只在 HTTP 预设中使用，纯发布和消费进程不注册采集层。
func (c BootConfig) CollectHTTP() bool {
	return config.BoolOr(c.MiddlewareEnabled, c.Enabled)
}

func (c BootConfig) ProviderOrDefault() string {
	if name := strings.ToLower(strings.TrimSpace(c.Provider)); name != "" {
		return name
	}
	return httprecord.ProviderMemory
}

func (c BootConfig) subscribe() bool {
	return c.ProviderOrDefault() != httprecord.ProviderMemory && c.Consumer.EnabledOrDefault()
}

// MaskSensitiveOrDefault 返回记录内容是否脱敏，未配置默认 true
func (c BootConfig) MaskSensitiveOrDefault() bool {
	if c.MaskSensitive == nil {
		return true
	}
	return *c.MaskSensitive
}

// ToConfig 转换为运行时配置
func (c BootConfig) ToConfig() httprecord.Config {
	return httprecord.Config{
		MiddlewareEnabled:   c.CollectHTTP(),
		SkipPaths:           c.SkipPaths,
		MaxRequestBodySize:  c.MaxRequestBodySize,
		MaxResponseBodySize: c.MaxResponseBodySize,
		RecordRequestBody:   c.RecordRequestBody,
		RecordResponseBody:  c.RecordResponseBody,
		MaskSensitive:       c.MaskSensitiveOrDefault(),
	}
}

// Validate 远端订阅可独立启用。内存队列和消费协程共享同一生命周期。
func (c BootConfig) Validate() error {
	if c.CollectHTTP() && !c.Enabled {
		return errs.New("http_record.middleware_enabled 需要 enabled=true")
	}
	if c.ProviderOrDefault() == httprecord.ProviderMemory && c.Consumer.Enabled != nil && *c.Consumer.Enabled != c.Enabled {
		return errs.New("http_record.consumer.enabled 使用 memory 时必须与 enabled 一致")
	}
	return nil
}

// ConfigSection 用于不装配 HTTP 采集的进程。
func ConfigSection() config.Section {
	return section(capability.Port{})
}

// HTTPConfigSection 用标准预设提供的分组校验采集层。
func HTTPConfigSection[T any](layers capability.Group[T]) func() config.Section {
	return func() config.Section { return section(layers.Port()) }
}

func section(layer capability.Port) config.Section {
	return plugin.SettingsFor(SectionKey, func(c BootConfig) []plugin.Role {
		var roles []plugin.Role
		if c.Enabled {
			roles = append(roles, plugin.Role{Switch: "enabled", Provides: []capability.Port{records.Service.Port()}})
		}
		if c.subscribe() {
			roles = append(roles, plugin.Role{Switch: "consumer.enabled", Entry: plugin.Worker})
		}
		if layer.Valid() {
			if c.CollectHTTP() {
				roles = append(roles, plugin.Role{Switch: "middleware_enabled", Provides: []capability.Port{layer}})
			}
		} else if config.BoolOr(c.MiddlewareEnabled, false) {
			roles = append(roles, plugin.Role{Switch: "middleware_enabled"})
		}
		return roles
	})
}
