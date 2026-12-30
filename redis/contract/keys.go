package cache

import (
	redisv9 "github.com/redis/go-redis/v9"

	"github.com/hwwadmin/yomi-boot-infra/redis"
	"github.com/hwwadmin/yomi-boot/plugin"
)

var (
	Client  = plugin.Define[*redisv9.Client]("redis.client")
	Service = plugin.Define[redis.RedisService]("redis.service")
)
