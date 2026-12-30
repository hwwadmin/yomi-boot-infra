package streamapi

import (
	"github.com/hwwadmin/yomi-boot/capability"
)

var (
	Publish   = capability.Define[Sender]("stream.publish")
	Consumers = capability.Define[Subscriptions]("stream.subscriptions")
)
