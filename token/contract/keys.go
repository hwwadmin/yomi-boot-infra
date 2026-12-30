package tokenapi

import (
	"github.com/hwwadmin/yomi-boot/capability"
)

var Service = capability.Define[TokenService]("token.service")
