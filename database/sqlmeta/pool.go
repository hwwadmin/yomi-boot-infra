// Package sqlmeta preserves non-secret pool metadata without a global pool registry.
package sqlmeta

import (
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
)

type Driver struct {
	driver.Driver
	Dialect   dialect.DbType
	Namespace string
	Slow      time.Duration
}

type Connector struct {
	driver.Connector
	Info *Driver
}

func (c Connector) Driver() driver.Driver { return c.Info }

func Namespace(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:16])
}

func New(kind dialect.DbType, dsn string, slow time.Duration) (Connector, error) {
	var c driver.Connector
	var namespace string
	switch kind {
	case dialect.MySQL:
		cfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			return Connector{}, err
		}
		c, err = mysql.NewConnector(cfg)
		if err != nil {
			return Connector{}, err
		}
		if cfg.DBName != "" {
			namespace = Namespace("mysql", cfg.Net, cfg.Addr, cfg.DBName)
		}
	case dialect.Postgres:
		cfg, err := pgx.ParseConfig(dsn)
		if err != nil {
			return Connector{}, err
		}
		c = stdlib.GetConnector(*cfg)
		if cfg.Database != "" {
			namespace = Namespace("postgres", cfg.Host, strconv.Itoa(int(cfg.Port)), cfg.Database, cfg.User, cfg.RuntimeParams["search_path"])
		}
	default:
		return Connector{}, fmt.Errorf("unsupported dialect %q", kind)
	}
	return Connector{c, &Driver{Driver: c.Driver(), Dialect: kind, Namespace: namespace, Slow: slow}}, nil
}

func Info(pool *sql.DB) Driver {
	if pool != nil {
		switch d := pool.Driver().(type) {
		case *Driver:
			return *d
		case *stdlib.Driver:
			return Driver{Dialect: dialect.Postgres}
		case mysql.MySQLDriver, *mysql.MySQLDriver:
			return Driver{Dialect: dialect.MySQL}
		}
	}
	return Driver{}
}
