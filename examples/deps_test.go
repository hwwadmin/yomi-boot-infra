package examples_test

import (
	"os/exec"
	"strings"
	"testing"
)

// 检验入口的实际传递依赖。精简应用不能通过日志、链路追踪或聚合包隐式引入 Web 栈。
func TestMinimalDependencies(t *testing.T) {
	const infra = "github.com/hwwadmin/yomi-boot-infra/"
	const runtimeWeb = "github.com/hwwadmin/yomi-boot/web"
	const kafka = "github.com/segmentio/kafka-go"
	const redis = "github.com/redis/go-redis/"
	db := []string{"github.com/go-sql-driver/", "github.com/jackc/"}
	for _, tc := range []struct {
		name               string
		targets, forbidden []string
	}{
		{"contracts", []string{
			infra + "eventapi/contract", infra + "redis/contract", infra + "token/contract", infra + "oss/contract",
			infra + "kafka/contract", infra + "redisstream/contract", infra + "httprecord/contract", infra + "distlock/contract",
			infra + "database/contract", infra + "ratelimit/contract",
		}, append(db, runtimeWeb, kafka, redis, "github.com/aws/", "github.com/aliyun/", "github.com/go-redsync/", "github.com/panjf2000/", "github.com/go-viper/", "gopkg.in/yaml")},

		{"ordinary-events", []string{infra + "event/normal"}, append(db, kafka, redis, infra+"database", infra+"distlock")},
		{"redis", []string{infra + "redis/plugin", infra + "redis/contract"}, []string{infra + "distlock", "github.com/go-redsync/"}},
		{"event-runtime", []string{infra + "event/plugin", infra + "event"}, []string{runtimeWeb, kafka, infra + "kafka", redis, "github.com/go-redsync/"}},
		{"events", []string{infra + "eventapi/contract"}, append(db, runtimeWeb, kafka, redis)},
		{"record-runtime", []string{infra + "httprecord/plugin", infra + "httprecord", infra + "httprecord/contract"}, append(db, runtimeWeb, kafka, redis)},
		{"message-adapters", []string{infra + "eventkafka", infra + "recordkafka/plugin", infra + "recordstream/plugin"}, append(db, runtimeWeb, kafka, redis, "github.com/panjf2000/")},
		{"record-http", []string{infra + "httprecord/recordhttp"}, append(db, kafka, redis, infra+"token")},
		{"ratelimit", []string{infra + "ratelimit/plugin", infra + "ratelimit/contract"}, append(db, runtimeWeb, kafka)},
		{"stream-worker", []string{"./stream-worker"}, append(db, runtimeWeb, kafka, infra+"oss")},
		{"infrastructure", []string{infra + "database/plugin", infra + "kafka/plugin", infra + "redisstream/plugin", infra + "idempotency/plugin"}, []string{runtimeWeb}},
		{"all", []string{"-test", "./..."}, []string{"github.com/gin-gonic/gin", "gorm.io/", "go.uber.org/zap"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"list", "-deps"}, tc.targets...)
			out, err := exec.CommandContext(t.Context(), "go", args...).CombinedOutput()
			if err != nil {
				t.Fatalf("go list: %v\n%s", err, out)
			}
			for dep := range strings.Lines(string(out)) {
				dep = strings.TrimSpace(dep)
				for _, prefix := range tc.forbidden {
					if strings.HasPrefix(dep, prefix) {
						t.Errorf("%s includes %s", tc.name, dep)
					}
				}
			}
		})
	}
}
