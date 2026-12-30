package tokenplugin

import (
	"slices"

	tokens "github.com/hwwadmin/yomi-boot-infra/token/contract"
	tokenhttp "github.com/hwwadmin/yomi-boot-infra/token/tokenhttp"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
	"github.com/hwwadmin/yomi-boot/web"
	"github.com/hwwadmin/yomi-boot/web/router"
)

// Middleware 注册 HTTP 鉴权。传 nil 时使用 token 配置中的免验证路径。
func Middleware(anonymousPaths []string) plugin.Definition {
	anonymousPaths = slices.Clone(anonymousPaths)
	return plugin.ConfiguredIfPresent("http.token", SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.EnabledOrDefault() {
			return plugin.Disabled("token.enabled=false")
		}
		return web.Middleware(700, []capability.Port{tokens.Service.Port()}, func(s plugin.Scope) router.Middleware {
			cfg := c.ToConfig()
			if anonymousPaths != nil {
				cfg.SkipValidatePaths = anonymousPaths
			}
			return tokenhttp.Middleware(plugin.MustGet(s, tokens.Service), cfg)
		})
	})
}
