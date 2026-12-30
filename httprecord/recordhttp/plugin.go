package recordhttp

import (
	records "github.com/hwwadmin/yomi-boot-infra/httprecord/contract"
	httprecordplugin "github.com/hwwadmin/yomi-boot-infra/httprecord/plugin"
	"github.com/hwwadmin/yomi-boot/boot/base"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/config"
	"github.com/hwwadmin/yomi-boot/plugin"
	"github.com/hwwadmin/yomi-boot/web"
	"github.com/hwwadmin/yomi-boot/web/router"
)

// Definition 将访问记录接入 HTTP 中间件。无需用户身份时可传入 nil。
func Definition(identity Identity) plugin.Definition {
	const key = httprecordplugin.SectionKey
	d := plugin.Definition{ID: "http.record", Sections: []string{key}, Decide: func(c *config.Config) (plugin.Spec, error) {
		if !c.Has(key) {
			return plugin.Disabled("http_record section removed"), nil
		}
		cfg := config.MustSection[httprecordplugin.BootConfig](c, key).ToConfig()
		if !cfg.MiddlewareEnabled {
			return plugin.Disabled("http_record.middleware_enabled=false"), nil
		}
		if err := cfg.Validate(); err != nil {
			return plugin.Spec{}, err
		}
		needs := []capability.Port{records.Service.Port(), base.App.Port(), base.Masking.Port()}
		return web.Middleware(300, needs, func(s plugin.Scope) router.Middleware {
			return Middleware(plugin.MustGet(s, records.Service), cfg, plugin.MustGet(s, base.App), plugin.MustGet(s, base.Masking), identity)
		}), nil
	}}
	return d.ActivatedBy(key + ".middleware_enabled")
}
