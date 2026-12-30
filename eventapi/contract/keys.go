package events

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	"github.com/hwwadmin/yomi-boot/capability"
)

type Sender interface {
	Publish(context.Context, wire.Event) error
	PublishInTx(context.Context, wire.Event) error
}

var (
	Transport = capability.Define[wire.Transport]("event.transport")
	Confirmed = capability.Define[wire.Transport]("event.transport.ack")
	Publisher = capability.Define[Sender]("event.publisher")
	Receiver  = capability.Define[wire.Receiver]("event.receiver")
)
