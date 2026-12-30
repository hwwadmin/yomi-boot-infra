package records

import (
	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	"github.com/hwwadmin/yomi-boot/capability"
)

var (
	Service = capability.Define[accesslog.Service]("record.service")
	Handler = capability.Define[accesslog.Handler]("record.handler")
)
