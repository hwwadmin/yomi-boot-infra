// HTTP 访问记录中间件上下文传递的回归测试
//
// @author zwei
package integration_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/recordhttp"
	"github.com/hwwadmin/yomi-boot-infra/token"
	tokenapi "github.com/hwwadmin/yomi-boot-infra/token/contract"
	tokenhttp "github.com/hwwadmin/yomi-boot-infra/token/tokenhttp"
	"github.com/hwwadmin/yomi-boot/appctx"
	"github.com/hwwadmin/yomi-boot/logger"
	"github.com/hwwadmin/yomi-boot/web/middleware"
	"github.com/hwwadmin/yomi-boot/web/middleware/httplog"
	"github.com/hwwadmin/yomi-boot/web/router"
)

// ctxCaptureService 记录投递时收到的上下文状态

type recordSink struct{ records []*accesslog.Record }

func (s *recordSink) Handle(_ context.Context, r *accesslog.Record) { s.records = append(s.records, r) }

type testAuth struct{ tokenapi.TokenService }

func (testAuth) Validate(context.Context, string) (*tokenapi.TokenSession, error) {
	return &tokenapi.TokenSession{UserID: 482}, nil
}

type orderAPI struct{}

func (orderAPI) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.PathValue("id"))
	})
}

func TestRecordSeesAuthenticatedRouteWithoutMutatingCaller(t *testing.T) {
	svc := &recordSink{}
	h, err := router.NewRouter("/api", []router.Registrar{orderAPI{}}, []router.Middleware{
		recordhttp.Middleware(svc, httprecord.Config{MiddlewareEnabled: true, RecordResponseBody: true}, appctx.NewAppCtx("shop", "test", "1"), nil, tokenapi.SessionIdentity),
		httplog.Middleware(logger.AccessConfig{}),
		middleware.Guard(router.Config{WriteTimeoutSeconds: 10}),
		tokenhttp.Middleware(testAuth{}, token.Config{MiddlewareEnabled: true}),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/api/orders/36", nil)
	req.Header.Set("Authorization", "Bearer test")
	out := httptest.NewRecorder()
	h.ServeHTTP(out, req)
	records := svc.records
	if len(records) != 1 || records[0].UserID != 482 || records[0].Route != "/api/orders/{id}" || records[0].Path != "/api/orders/36" || records[0].ResponseBody != "36" || out.Body.String() != "36" {
		t.Fatalf("records=%+v response=%s", records, out.Body)
	}
	if _, ok := tokenapi.SessionFromContext(req.Context()); ok || req.Context().Err() != nil {
		t.Fatal("caller inherited downstream context")
	}
}
