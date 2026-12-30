package main

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	redisv9 "github.com/redis/go-redis/v9"

	streamapi "github.com/hwwadmin/yomi-boot-infra/redisstream/contract"
	"github.com/hwwadmin/yomi-boot-infra/redistest"
	"github.com/hwwadmin/yomi-boot/app"
)

func TestStreamWorkerAcknowledgesBeforeClose(t *testing.T) {
	client, cleanup := redistest.NewClient(t)
	defer cleanup()
	t.Setenv("YOMI_REDIS_ADDR", client.Options().Addr)
	t.Setenv("YOMI_REDIS_DB", strconv.Itoa(client.Options().DB))
	id, err := client.XAdd(t.Context(), &redisv9.XAddArgs{Stream: "demo:orders", Values: map[string]any{"payload": "order"}}).Result()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var processed []string
	r, err := build("config.yml", func(_ context.Context, entry streamapi.Entry) streamapi.HandleResult {
		processed = append(processed, entry.ID)
		cancel()
		return streamapi.HandleAck
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Run(ctx); err != nil {
		t.Fatal(err)
	}
	s := r.Snapshot()
	if s.Resources["redisstream-consumer"] != app.Released || s.Resources["redis"] != app.Released || s.Tasks["orders"] != 0 {
		t.Fatal(s)
	}
	pending, err := client.XPending(t.Context(), "demo:orders", "order-workers").Result()
	if err != nil || pending.Count != 0 || !slices.Equal(processed, []string{id}) {
		t.Fatalf("processed=%v pending=%v err=%v", processed, pending, err)
	}
}
