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

	preset "github.com/hwwadmin/yomi-boot-infra/standard"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/logger"
	"github.com/hwwadmin/yomi-boot/web"
	"github.com/hwwadmin/yomi-boot/web/response"
	"github.com/hwwadmin/yomi-boot/web/router"
)

func TestDevListenAddr(t *testing.T) {
	c, err := Load(filepath.Join("config", "dev.yml"))
	if err != nil {
		t.Fatal(err)
	}
	l, err := preset.NewListener(c.Config, &preset.Services{}, web.Routing{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := l.Server.Addr; got != "127.0.0.1:8081" {
		t.Fatalf("dev 监听地址 = %q, want 127.0.0.1:8081", got)
	}
}

// 两个引擎同时处理相同请求。每次写出各自的响应和脱敏日志，停止其中一个不能影响另一个。
type instanceAPI struct {
	response.DefaultEncoder
	name string
}

func (api instanceAPI) EncodeSuccess(w http.ResponseWriter, req *http.Request, _ any) {
	_, _ = io.WriteString(w, api.name)
}

func (api instanceAPI) Routes(register func(string, http.HandlerFunc)) {
	register("GET /probe", func(w http.ResponseWriter, req *http.Request) {
		logger.Info(req.Context(), "probe."+api.name, "phone", "unmasked-value")
		response.For(req).EncodeSuccess(w, req, nil)
	})
}

type runningInstance struct {
	r              *app.Runtime
	url, dir, name string
}

func startInstance(t *testing.T, ctx context.Context, name, zone string, sink logger.Sink, layers ...router.Middleware) runningInstance {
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
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	r := app.New(app.Options{}, func(ctx context.Context, r *app.Runtime) error {
		s, err := Open(ctx, r, c)
		if err != nil {
			return err
		}
		api := instanceAPI{name: name}
		l, err := preset.NewListener(c.Config, s.Services, web.Routing{Encoder: api, Registrars: []router.Registrar{api}, Middlewares: layers}, nil)
		if err != nil {
			return err
		}
		l.Listen = func(context.Context, string, string) (net.Listener, error) { return ln, nil }
		bind := s.Log.BindContext
		if sink != nil {
			bind = logger.Binding{Sink: sink, Masking: s.Masking}.BindContext
		}
		web.Serve(r, l, bind)
		return nil
	})
	go func() { _ = r.Run(ctx) }()
	t.Cleanup(func() {
		r.RequestStop(nil)
		wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := r.Wait(wait); err != nil {
			t.Error(err)
		}
	})
	for r.Snapshot().State != app.Running {
		if s := r.Snapshot(); s.State == app.Stopped || ctx.Err() != nil {
			t.Fatalf("startup: %+v", s)
		}
		time.Sleep(time.Millisecond)
	}
	return runningInstance{r: r, url: "http://" + ln.Addr().String() + "/probe", dir: dir, name: name}
}
