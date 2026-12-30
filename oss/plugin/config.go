// Package ossplugin 绑定对象存储配置并提供存储服务。
package ossplugin

import (
	"strings"
	"time"

	"github.com/hwwadmin/yomi-boot-infra/oss"
	storage "github.com/hwwadmin/yomi-boot-infra/oss/contract"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/config"
	"github.com/hwwadmin/yomi-boot/errs"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const SectionKey = "oss"

// BootConfig 表示对象存储访问配置（启动期 YAML 绑定）
type BootConfig struct {
	Enabled                 *bool            `mapstructure:"enabled"`                    // Enabled 是否启用；未配置默认 false
	Provider                string           `mapstructure:"provider"`                   // Provider 是 rustfs、s3 或 alioss
	PublicBaseURL           string           `mapstructure:"public_base_url"`            // PublicBaseURL 是固定访问 URL 的全局基址（多桶共用）
	MaxPresignExpirySeconds int              `mapstructure:"max_presign_expiry_seconds"` // MaxPresignExpirySeconds 预签名有效期上限（秒）；0 表示由实现默认
	RustFS                  oss.RustFSConfig `mapstructure:"rustfs"`                     // RustFS 是 RustFS 访问配置
	S3                      oss.S3Config     `mapstructure:"s3"`                         // S3 是 AWS S3 访问配置
	AliOSS                  oss.AliOSSConfig `mapstructure:"alioss"`                     // AliOSS 是阿里云 OSS 访问配置
}

// EnabledOrDefault 返回是否启用对象存储，未配置默认 false
func (c BootConfig) EnabledOrDefault() bool {
	return config.BoolOrDefault(c.Enabled)
}

// Validate 校验对象存储配置语义（仅 enabled=true 时校验）
func (c BootConfig) Validate() error {
	if !c.EnabledOrDefault() {
		return nil
	}
	if c.MaxPresignExpirySeconds < 0 {
		return errs.New("oss.max_presign_expiry_seconds 不能小于 0")
	}
	return c.ToConfig().Validate()
}

// ToConfig 将启动配置转换为运行时构造配置；调用方须先保证 Validate 通过。
func (c BootConfig) ToConfig() oss.Config {
	provider := oss.Provider(strings.ToLower(strings.TrimSpace(c.Provider)))
	out := oss.Config{
		Provider:      provider,
		PublicBaseURL: strings.TrimSpace(c.PublicBaseURL),
		RustFS:        c.RustFS,
		S3:            c.S3,
		AliOSS:        c.AliOSS,
	}
	if c.MaxPresignExpirySeconds > 0 {
		out.MaxPresignExpiry = time.Duration(c.MaxPresignExpirySeconds) * time.Second
	}
	return out
}

// ConfigSection 返回 oss 配置段
func ConfigSection() config.Section {
	return plugin.SettingsFor(SectionKey, func(c BootConfig) []plugin.Role {
		if !c.EnabledOrDefault() {
			return nil
		}
		return []plugin.Role{{Switch: "enabled", Provides: []capability.Port{storage.Primary.Port()}}}
	})
}
