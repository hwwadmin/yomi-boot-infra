package standard

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-boot/logger"
)

type testSink chan string

func (s testSink) Log(_ context.Context, level logger.Level, msg string, kv ...any) {
	if msg == "probe.custom" || level == logger.LevelAccess {
		s <- fmt.Sprint(level, " ", msg, " ", kv)
	}
}

func TestStandardCustomLogSink(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	sink := make(testSink, 8)
	inst := startInstance(t, ctx, "custom", "UTC", sink)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, inst.url, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	for _, want := range []string{"info probe.custom", "access "} {
		select {
		case got := <-sink:
			if !strings.HasPrefix(got, want) || !strings.Contains(got, "traceparent") || strings.Contains(got, "unmasked-value") || want == "info probe.custom" && !strings.Contains(got, "masked-custom") {
				t.Fatal(got)
			}
		case <-ctx.Done():
			t.Fatal("missing", want)
		}
	}
}

func TestOrderedMiddleware(t *testing.T) {
	layer := func(name string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Add("X-Layer", name)
				next.ServeHTTP(w, r)
			})
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	inst := startInstance(t, ctx, "lite", "UTC", nil, layer("first"), layer("second"), layer("third"))
	res, err := http.Get(inst.url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != 200 || !slices.Equal(res.Header.Values("X-Layer"), []string{"first", "second", "third"}) {
		t.Fatal(res.StatusCode, res.Header)
	}
}

func TestStreamSettingsAreIndependent(t *testing.T) {
	for _, flags := range []string{"publisher_enabled: true, block_ms: -1", "consumer_enabled: true, publish_worker: {work_num: -1}"} {
		if _, err := Load(configFile(t, 8080, "redis: {enabled: true, addr: 'localhost:6379'}\nredis_stream: {"+flags+"}")); err != nil {
			t.Fatal(err)
		}
	}
}
