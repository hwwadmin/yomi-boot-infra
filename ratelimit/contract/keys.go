package ratelimit

import (
	redisratelimit "github.com/hwwadmin/yomi-boot-infra/ratelimit"
	"github.com/hwwadmin/yomi-boot/capability"
)

var (
	Limit    = capability.Define[redisratelimit.LimitService]("limit.service")
	Enforced = capability.Define[redisratelimit.LimitService]("limit.enforced")
)
