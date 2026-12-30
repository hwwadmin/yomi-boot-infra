// Package locks 定义分布式锁工厂的能力。
package locks

import (
	"github.com/hwwadmin/yomi-boot-infra/distlock"
	"github.com/hwwadmin/yomi-boot/capability"
)

var Factory = capability.Define[distlock.DistLockFactory]("lock.factory")
