package tokensetup

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	tokenapi "github.com/hwwadmin/yomi-boot-infra/token/contract"
	"github.com/hwwadmin/yomi-boot/config"
)

// 无令牌请求不应调用 Validate。
type unusedService struct{ tokenapi.TokenService }

func TestAnonymousPaths(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(file, []byte("token: {enabled: true, store_prefix: test, token_ttl_minutes: 5, skip_validate_paths: [/config]}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name             string
		explicit, routes []string
		allow            string
	}{
		{"config", nil, nil, "/config"},
		{"routes", nil, []string{"/route"}, "/route"},
		{"empty routes", nil, []string{}, ""},
		{"explicit", []string{"/explicit"}, []string{"/route"}, "/explicit"},
		{"empty explicit", []string{}, []string{"/route"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg BootConfig
			if err := config.Load(file, config.Bind(SectionKey, &cfg)); err != nil {
				t.Fatal(err)
			}
			handler := Middleware(unusedService{}, cfg, tc.explicit, tc.routes)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
			for _, path := range []string{"/config", "/route", "/explicit", "/private"} {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
				if (rec.Code == http.StatusNoContent) != (path == tc.allow) {
					t.Errorf("%s: %d %s", path, rec.Code, rec.Body)
				}
			}
		})
	}
}
