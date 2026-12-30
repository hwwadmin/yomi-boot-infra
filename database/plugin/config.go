package dbplugin

import (
	db "github.com/hwwadmin/yomi-boot-infra/database"
	database "github.com/hwwadmin/yomi-boot-infra/database/contract"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/config"
	"github.com/hwwadmin/yomi-boot/errs"
	"github.com/hwwadmin/yomi-boot/plugin"
)

// SectionKey YAML 根 key
const SectionKey = "db"

// BootConfig 表示 db 配置段的 YAML 绑定
type BootConfig struct {
	Enabled   *bool `mapstructure:"enabled"` // Enabled 是否启用数据库，未配置默认 false
	db.Config `mapstructure:",squash"`
}

// EnabledOrDefault 返回是否启用数据库，未配置默认 false
func (c BootConfig) EnabledOrDefault() bool {
	return config.BoolOrDefault(c.Enabled)
}

// Validate 校验 db 配置段语义（仅 enabled=true 时校验）
func (c BootConfig) Validate() error {
	if !c.EnabledOrDefault() {
		return nil
	}
	if err := c.Config.Validate(); err != nil {
		return errs.Wrap(err, "%s", SectionKey)
	}
	return nil
}

// ConfigSection 返回 db 配置段
func ConfigSection() config.Section {
	return plugin.SettingsFor(SectionKey, func(c BootConfig) []plugin.Role {
		if !c.EnabledOrDefault() {
			return nil
		}
		return []plugin.Role{{Switch: "enabled", Provides: []capability.Port{database.Primary.Port()}}}
	})
}
