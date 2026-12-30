package standard

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/logger"
	"github.com/hwwadmin/yomi-boot/plugin"
	"github.com/hwwadmin/yomi-boot/web"
	"github.com/hwwadmin/yomi-boot/web/httpserver"
	"github.com/hwwadmin/yomi-boot/web/response"
	"github.com/hwwadmin/yomi-boot/web/router"
)

// 两个引擎同时处理相同请求。每次写出各自的响应和脱敏日志，停止其中一个不能影响另一个。
type instanceAPI struct {
	response.DefaultEncoder
	name string
}

func (api instanceAPI) EncodeSuccess(w http.ResponseWriter, req *http.Request, _ any) {
	_, _ = io.WriteString(w, api.name)
}

func (api instanceAPI) Routes(group *http.ServeMux) {
	group.HandleFunc("GET /probe", func(w http.ResponseWriter, req *http.Request) {
		logger.Info(req.Context(), "probe."+api.name, "phone", "unmasked-value")
		response.For(req).EncodeSuccess(w, req, nil)
	})
}

type runningInstance struct {
	r              *app.Runtime
	url, dir, name string
}

func startInstance(t *testing.T, ctx context.Context, name, zone string, customize ...func(*app.Builder)) runningInstance {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	cfg := fmt.Sprintf(`app: {name: %s, env: test, timezone: %s}
log:
  dir: %s
  console_enabled: false
  mask_sensitive: true
  rotation: {max_size_mb: 1, retention_days: 1, max_backups: 1, max_total_mb: 1}
http: {port: 8080}
snowflake: {worker_id: 1}
masking:
  placeholder: masked-%s
  rules:
    - keys: [phone]
      strategy: redact
`, name, zone, filepath.ToSlash(dir), name)
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	b, err := New(app.Options{ConfigPath: path})
	if err != nil {
		t.Fatal(err)
	}
	for _, apply := range customize {
		apply(b)
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	if err = b.ReplaceImplementation("http.listen", func() plugin.Unit {
		return &httpserver.Listener{Server: &http.Server{}, Listen: func(context.Context, string, string) (net.Listener, error) { return ln, nil }}
	}); err != nil {
		t.Fatal(err)
	}
	api := instanceAPI{name: name}
	if err = b.Use(web.Wire(nil, func(context.Context, plugin.Scope) (web.Routing, error) {
		return web.Routing{Encoder: api, Registrars: []router.Registrar{api}}, nil
	})); err != nil {
		t.Fatal(err)
	}
	r, err := b.Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = r.Run(ctx) }()
	t.Cleanup(func() {
		r.RequestStop(nil)
		wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := r.Wait(wait); err != nil {
			t.Error(err)
		}
	})
	for !r.Snapshot().Ready {
		if s := r.Snapshot(); s.State == app.Failed || s.State == app.Stopped || ctx.Err() != nil {
			t.Fatalf("startup: %+v", s)
		}
		time.Sleep(time.Millisecond)
	}
	return runningInstance{r: r, url: "http://" + ln.Addr().String() + "/probe", dir: dir, name: name}
}
