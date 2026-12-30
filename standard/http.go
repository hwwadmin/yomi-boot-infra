package standard

import (
	"errors"

	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/recordhttp"
	tokenapi "github.com/hwwadmin/yomi-boot-infra/token/contract"
	tokensetup "github.com/hwwadmin/yomi-boot-infra/token/setup"
	"github.com/hwwadmin/yomi-boot/web"
	"github.com/hwwadmin/yomi-boot/web/httpserver"
	"github.com/hwwadmin/yomi-boot/web/router"
)

// NewListener 按固定顺序组装中间件。请求记录在鉴权外层采集，业务中间件在鉴权之后执行。
func NewListener(c Config, s *Services, routes web.Routing, records accesslog.Service) (*httpserver.Listener, error) {
	var capture []router.Middleware
	if c.Record.CollectHTTP() {
		if records == nil {
			return nil, errors.New("http_record: missing record service")
		}
		capture = append(capture, recordhttp.Middleware(records, c.Record.ToConfig(), s.App, s.Masking, tokenapi.SessionIdentity))
	}
	chain := c.Web.Middleware(capture...)
	if c.Token.EnabledOrDefault() {
		if s.Tokens == nil {
			return nil, errors.New("token: missing service")
		}
		chain = append(chain, tokensetup.Middleware(s.Tokens, c.Token, nil, routes.AnonymousPaths))
	}
	return web.NewListener(c.Web.HTTP.ToConfig(), routes, chain...)
}
