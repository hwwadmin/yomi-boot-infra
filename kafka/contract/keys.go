package broker

import (
	"github.com/hwwadmin/yomi-boot-infra/kafka"
	"github.com/hwwadmin/yomi-boot/plugin"
)

var (
	Publish   = plugin.Define[kafka.Sender]("kafka.publish")
	Consumers = plugin.Define[kafka.Subscriptions]("kafka.subscriptions")
)
