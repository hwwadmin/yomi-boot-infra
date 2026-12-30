package tokens

import (
	"github.com/hwwadmin/yomi-boot-infra/token"
	"github.com/hwwadmin/yomi-boot/plugin"
)

var Service = plugin.Define[token.TokenService]("token.service")
