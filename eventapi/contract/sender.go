package events

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
)

type Sender interface {
	Publish(context.Context, wire.Event) error
	PublishInTx(context.Context, wire.Event) error
}
