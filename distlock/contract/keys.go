// Package locks 定义分布式锁工厂的能力。
package locks

import (
	"github.com/hwwadmin/yomi-boot-infra/distlock"
	"github.com/hwwadmin/yomi-boot/plugin"
)

var Factory = plugin.Define[distlock.DistLockFactory]("lock.factory")
