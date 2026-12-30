package standard

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/boot"
	"github.com/hwwadmin/yomi-boot/web"
)

func configFile(t *testing.T, port int, extra string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "app.yml")
	body := fmt.Sprintf(`app:
  name: boot-test
  env: test
  timezone: UTC
log:
  dir: %s
  rotation:
    max_size_mb: 1
    retention_days: 1
    max_backups: 1
    max_total_mb: 1
http:
  port: %d
snowflake: {worker_id: 1}
%s`, filepath.ToSlash(filepath.Join(dir, "logs")), port, extra)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestServeReturnsWiringError(t *testing.T) {
	c, err := Load(configFile(t, 8080, ""))
	if err != nil {
		t.Fatal(err)
	}
	stop := errors.New("stop wiring")
	r := app.New(app.Options{}, func(ctx context.Context, r *app.Runtime) error {
		if _, err := Open(ctx, r, c); err != nil {
			return err
		}
		return stop
	})
	if err := boot.Serve(r); !errors.Is(err, stop) || r.Snapshot().Resources["logger"] != app.Released {
		t.Fatal(err, r.Snapshot())
	}
}

func TestStandardBindFailure(t *testing.T) {
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	c, err := Load(configFile(t, ln.Addr().(*net.TCPAddr).Port, ""))
	if err != nil {
		t.Fatal(err)
	}
	r := New(c, web.Routing{}, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err = r.Run(ctx)
	if err == nil || !strings.Contains(err.Error(), "http.listen") {
		t.Fatal(err)
	}
	resources := r.Snapshot().Resources
	if len(resources) != 2 || resources["logger"] != app.Released || resources["http.listen"] != app.Released {
		t.Fatal(resources)
	}
}

func TestStandardRequiresDependenciesBeforeConnecting(t *testing.T) {
	for _, tc := range []struct{ extra, missing string }{
		{"token: {enabled: true, token_ttl_minutes: 10, store_prefix: boot}", "redis"},
		{"event: {publisher_enabled: true}", "db"},
		{"redis_stream: {consumer_enabled: true}", "redis"},
		{"ratelimit: {enabled: true, key_prefix: demo}", "redis"},
	} {
		if _, err := Load(configFile(t, 8080, tc.extra)); err == nil || !strings.Contains(err.Error(), tc.missing) {
			t.Errorf("%s: %v", tc.extra, err)
		}
	}
}
