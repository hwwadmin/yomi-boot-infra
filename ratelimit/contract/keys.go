package ratelimit

import (
	redisratelimit "github.com/hwwadmin/yomi-boot-infra/ratelimit"
	"github.com/hwwadmin/yomi-boot/plugin"
)

var (
	Limit    = plugin.Define[redisratelimit.LimitService]("limit.service")
	Enforced = plugin.Define[redisratelimit.LimitService]("limit.enforced")
)
