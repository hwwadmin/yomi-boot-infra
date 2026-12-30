package kafkaapi

import (
	"github.com/hwwadmin/yomi-boot/capability"
)

var (
	Publish   = capability.Define[Sender]("kafka.publish")
	Consumers = capability.Define[Subscriptions]("kafka.subscriptions")
)
