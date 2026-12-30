// HTTP 访问记录中间件上下文传递的回归测试
//
// @author zwei
package recordhttp

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	"github.com/hwwadmin/yomi-boot/appctx"
	"github.com/hwwadmin/yomi-boot/traceid"
	"github.com/hwwadmin/yomi-boot/web/httptestutil"
	"github.com/hwwadmin/yomi-boot/web/middleware"
	"github.com/hwwadmin/yomi-boot/web/middleware/httptrace"
	"github.com/hwwadmin/yomi-boot/web/router"
)

// ctxCaptureService 记录投递时收到的上下文状态
type ctxCaptureService struct {
	mu      sync.Mutex
	ctxErr  error
	traceID string
}

// Handle 记录 ctx 的取消状态与链路 ID
func (s *ctxCaptureService) Handle(ctx context.Context, _ *accesslog.Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ctxErr = ctx.Err()
	s.traceID = traceid.FromContext(ctx)
}

// TestMiddlewareHandleContextAlive 验证后置采集投递使用未被后续中间件取消的请求上下文
func TestMiddlewareHandleContextAlive(t *testing.T) {
	svc := &ctxCaptureService{}
	app := appctx.NewAppCtx("svc", "dev", "v1")
	engine := httptestutil.New()
	engine.Use(httptrace.Middleware())
	engine.Use(Middleware(svc, httprecord.Config{MiddlewareEnabled: true}, app, nil, nil))
	engine.Use(middleware.Guard(router.Config{Port: 8080, ReadTimeoutSeconds: 10, WriteTimeoutSeconds: 15}))
	engine.HandleFunc("GET /x", func(w http.ResponseWriter, req *http.Request) { _, _ = io.WriteString(w, "ok") })

	engine.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))

	svc.mu.Lock()
	defer svc.mu.Unlock()
	if svc.ctxErr != nil {
		t.Fatalf("Handle 收到的 ctx 已结束: %v", svc.ctxErr)
	}
	if svc.traceID == "" {
		t.Fatal("Handle 收到的 ctx 缺少 traceparent")
	}
}
