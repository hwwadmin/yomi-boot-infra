package sqlkit

import (
	"database/sql"
	"strings"

	"github.com/hwwadmin/yomi-boot-infra/database/dialect"
	"github.com/hwwadmin/yomi-boot-infra/database/sqlmeta"
	"github.com/jackc/pgx/v5"
)

// Filter 保存仓储提供的固定条件和对应的绑定值。每组条件单独加括号，
// 避免关键字中的 OR 绕过删除标记和状态过滤。
type Filter struct {
	condition string
	args      []any
	hasLike   bool
}

// And 追加固定 SQL 条件，所有外部输入通过 args 传递。
func (f *Filter) And(condition string, args ...any) {
	if f.condition != "" {
		f.condition += " AND "
	}
	f.condition += "(" + condition + ")"
	f.args = append(f.args, args...)
}

// AndLike 为固定 SQL 条件中的每一个问号绑定同一个包含匹配词。空白输入不追加条件。
func (f *Filter) AndLike(condition, keyword string) {
	keyword = strings.TrimSpace(keyword)
	if keyword == "" {
		return
	}
	pattern := LikeFull(keyword)
	args := make([]any, strings.Count(condition, "?"))
	for i := range args {
		args[i] = pattern
	}
	f.And(condition, args...)
	f.hasLike = true
}

func (f Filter) queryArgs(pool *sql.DB) []any {
	// 为分页追加 LIMIT、OFFSET 时不要改写原过滤条件的底层数组。
	args := f.args[:len(f.args):len(f.args)]
	if f.hasLike && sqlmeta.Info(pool).Dialect == dialect.Postgres {
		// pgx 复用通用计划时可能按时间索引扫描整个窗口，跳过更有选择性的三元组索引。
		// 仅本次查询使用未命名的参数化语句，不改变连接配置和事务状态。
		return append([]any{pgx.QueryExecModeExec}, args...)
	}
	return args
}
