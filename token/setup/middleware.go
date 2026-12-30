package tokensetup

import (
	"slices"

	tokens "github.com/hwwadmin/yomi-boot-infra/token/contract"
	tokenhttp "github.com/hwwadmin/yomi-boot-infra/token/tokenhttp"
	"github.com/hwwadmin/yomi-boot/web/router"
)

// Middleware 显式路径优先，其次读取路由声明，最后沿用 token 配置。
func Middleware(service tokens.TokenService, c BootConfig, paths, routes []string) router.Middleware {
	cfg := c.ToConfig()
	if paths == nil {
		paths = routes
	}
	if paths != nil {
		cfg.SkipValidatePaths = slices.Clone(paths)
	}
	return tokenhttp.Middleware(service, cfg)
}
