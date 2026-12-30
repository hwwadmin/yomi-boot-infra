// Package standard 组合 HTTP 服务常用的 SQL、Redis、令牌和限流组件。
package standard

import (
	"context"
	"fmt"

	redisv9 "github.com/redis/go-redis/v9"

	database "github.com/hwwadmin/yomi-boot-infra/database/contract"
	dbsetup "github.com/hwwadmin/yomi-boot-infra/database/setup"
	"github.com/hwwadmin/yomi-boot-infra/database/tx"
	"github.com/hwwadmin/yomi-boot-infra/distlock"
	"github.com/hwwadmin/yomi-boot-infra/distlock/redislock"
	httprecordsetup "github.com/hwwadmin/yomi-boot-infra/httprecord/setup"
	redisratelimit "github.com/hwwadmin/yomi-boot-infra/ratelimit"
	limitsetup "github.com/hwwadmin/yomi-boot-infra/ratelimit/setup"
	"github.com/hwwadmin/yomi-boot-infra/redis"
	cache "github.com/hwwadmin/yomi-boot-infra/redis/contract"
	redissetup "github.com/hwwadmin/yomi-boot-infra/redis/setup"
	"github.com/hwwadmin/yomi-boot-infra/snowflake"
	snowflakesetup "github.com/hwwadmin/yomi-boot-infra/snowflake/setup"
	"github.com/hwwadmin/yomi-boot-infra/token"
	"github.com/hwwadmin/yomi-boot-infra/token/redisstore"
	tokensetup "github.com/hwwadmin/yomi-boot-infra/token/setup"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/boot"
	"github.com/hwwadmin/yomi-boot/boot/base"
	"github.com/hwwadmin/yomi-boot/config"
)

type Config struct {
	Web       boot.Config
	DB        dbsetup.BootConfig
	Redis     redissetup.BootConfig
	Token     tokensetup.BootConfig
	Record    httprecordsetup.BootConfig
	Snowflake snowflakesetup.BootConfig
	RateLimit limitsetup.BootConfig
}

func (c *Config) Sections() []config.Section {
	return append(c.Web.Sections(),
		config.Bind(dbsetup.SectionKey, &c.DB),
		config.Bind(redissetup.SectionKey, &c.Redis),
		config.Bind(tokensetup.SectionKey, &c.Token),
		config.Bind(httprecordsetup.SectionKey, &c.Record),
		config.Bind(snowflakesetup.SectionKey, &c.Snowflake),
		config.Bind(limitsetup.SectionKey, &c.RateLimit))
}

// Validate 检查跨配置段约束。各段自身的校验在 config.Load 时完成。
func (c Config) Validate() error {
	if !c.Redis.EnabledOrDefault() && (c.Token.EnabledOrDefault() || c.RateLimit.EnabledOrDefault()) {
		return fmt.Errorf("redis.enabled is required for token or ratelimit")
	}
	if c.Record.CollectHTTP() {
		return c.Record.ToConfig().Validate()
	}
	return nil
}

// Services 仅供应用启动代码传参，业务对象直接接收各自需要的接口。
type Services struct {
	*base.Services
	RedisClient *redisv9.Client
	DB          database.Source
	Tx          tx.Executor
	Redis       cache.Commands
	Locks       distlock.DistLockFactory
	IDs         snowflake.Generator
	Tokens      *token.Service
	Limiter     redisratelimit.LimitService
}

// Open 在 app 的启动函数内调用。任何后续错误由 Run 统一回滚。
func Open(ctx context.Context, r *app.Runtime, c Config) (*Services, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	b, err := base.Open(ctx, r, c.Web.Config)
	if err != nil {
		return nil, err
	}
	ctx = b.Log.BindContext(ctx)
	ids, err := snowflake.NewGenerator(int64(c.Snowflake.ToConfig().WorkerID))
	if err != nil {
		return nil, err
	}
	s := &Services{Services: b, IDs: ids, Limiter: redisratelimit.NewNoop()}
	if c.DB.EnabledOrDefault() {
		s.DB, err = dbsetup.Open(ctx, r, c.DB.Config)
		if err != nil {
			return nil, err
		}
		s.Tx, err = dbsetup.LocalTx(s.DB)
		if err != nil {
			return nil, err
		}
	}
	if c.Redis.EnabledOrDefault() {
		client, err := redissetup.Open(ctx, r, c.Redis.Config)
		if err != nil {
			return nil, err
		}
		s.RedisClient = client
		s.Redis = redis.NewRedisHelper(client, redis.WithCommandTimeout(c.Redis.CommandTimeout()))
		s.Locks, err = redislock.NewFactory(client)
		if err != nil {
			return nil, err
		}
		if c.RateLimit.EnabledOrDefault() {
			s.Limiter = redisratelimit.New(s.Redis, c.RateLimit.ToConfig())
		}
		if c.Token.EnabledOrDefault() {
			s.Tokens = token.NewService(token.NewUUIDGenerator(), redisstore.NewRedisStore(s.Redis), c.Token.ToConfig(), s.Locks)
		}
	}
	return s, nil
}
