package redisstream

import (
	"context"
	"strings"
	"testing"

	streamapi "github.com/hwwadmin/yomi-boot-infra/redisstream/contract"
	"github.com/hwwadmin/yomi-boot-infra/redistest"
)

func TestManagedSubscriptionRequiresContextTimeout(t *testing.T) {
	client, cleanup := redistest.NewClient(t)
	defer cleanup()
	manager, err := NewSubscriptions(Config{}, client)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = manager.Close() }()
	err = manager.Subscribe(t.Context(), nil, "orders", streamapi.GroupConfig{Stream: "orders", Group: "g", Consumer: "worker"}, func(context.Context, streamapi.Entry) streamapi.HandleResult { return streamapi.HandleAck })
	if err == nil || !strings.Contains(err.Error(), "ContextTimeoutEnabled") {
		t.Fatal(err)
	}
	if n, err := client.Exists(t.Context(), "orders").Result(); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}
