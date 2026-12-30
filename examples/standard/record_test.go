package standard

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	preset "github.com/hwwadmin/yomi-boot-infra/standard"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/task"
	"github.com/hwwadmin/yomi-boot/web"
	"github.com/hwwadmin/yomi-boot/web/router"
)

func TestRecordCollection(t *testing.T) {
	for _, tc := range []struct {
		name, flags string
		invalid     bool
		want        int32
	}{
		{"default", "", false, 1},
		{"null", ", middleware_enabled: null", false, 1},
		{"empty", ", middleware_enabled: ''", true, 0},
		{"empty env", ", middleware_enabled: '${YOMI_TEST_COLLECT:true}'", true, 0},
		{"numeric", ", middleware_enabled: 2", true, 0},
		{"enabled", ", middleware_enabled: true", false, 1},
		{"disabled", ", middleware_enabled: false", false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("YOMI_TEST_COLLECT", "")
			c, err := Load(configFile(t, 8082, "http_record: {enabled: true, provider: memory"+tc.flags+"}"))
			if tc.invalid {
				if err == nil || !strings.Contains(err.Error(), "http_record.middleware_enabled") {
					t.Fatal(err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var received atomic.Int32
			response := httptest.NewRecorder()
			r := app.New(app.Options{}, func(ctx context.Context, r *app.Runtime) error {
				s, err := Open(ctx, r, c)
				if err != nil {
					return err
				}
				service, err := s.records(r, c.Record, func(_ context.Context, record *accesslog.Record) accesslog.Result {
					if record.Path == "/probe" {
						received.Add(1)
					}
					return accesslog.HandleOK()
				})
				if err != nil {
					return err
				}
				l, err := preset.NewListener(c.Config, s.Services, web.Routing{Registrars: []router.Registrar{instanceAPI{name: "ok"}}}, service)
				if err != nil {
					return err
				}
				r.Manage("probe", app.Hooks{Entry: true, Bind: s.Log.BindContext, Start: func(_ context.Context, g task.Group) error {
					return g.Loop("probe", func(w task.Work) error {
						l.Server.Handler.ServeHTTP(response, httptest.NewRequestWithContext(w.Active, "GET", "/probe", nil))
						r.RequestStop(nil)
						return nil
					})
				}})
				return nil
			})
			if err := r.Run(t.Context()); err != nil || received.Load() != tc.want || response.Code != 200 {
				t.Fatal(err, received.Load(), response.Code)
			}
		})
	}
}

func TestCaptureLimitsOnlyApplyWhileCollecting(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		flags := "false"
		if enabled {
			flags = "true"
		}
		_, err := Load(configFile(t, 8080, "http_record: {enabled: true, middleware_enabled: "+flags+", max_request_body_size: -1}"))
		if enabled != (err != nil) {
			t.Fatalf("enabled=%t err=%v", enabled, err)
		}
	}
}
