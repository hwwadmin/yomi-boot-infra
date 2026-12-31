package sqlkit

import (
	"math"
	"slices"
	"strings"
	"testing"
)

func TestPageWindow(t *testing.T) {
	for _, tc := range []struct {
		page, size    int
		total, offset int64
		limit         int
		ok            bool
	}{
		{0, 1, 1, 0, 0, false},
		{1, 0, 1, 0, 0, false},
		{2, 123, 124, 123, 123, true},
		{2, 10, 10, 0, 0, false},
		{3, 10, 21, 20, 10, true},
		{1, 10, 0, 0, 0, false},
		{math.MaxInt, 100, math.MaxInt, 0, 0, false},
	} {
		offset, limit, ok := pageWindow(tc.page, tc.size, tc.total)
		if offset != tc.offset || limit != tc.limit || ok != tc.ok {
			t.Fatalf("%+v 得到 offset=%d limit=%d ok=%v", tc, offset, limit, ok)
		}
	}
}

func TestFilterAndLike(t *testing.T) {
	var f Filter
	f.AndLike("a LIKE ?", "  ")
	if f.condition != "" || len(f.args) > 0 || f.hasLike {
		t.Fatal("空搜索词不应追加条件或改变执行模式")
	}
	f.And("status = ?", "active")
	f.AndLike("a LIKE ? OR b LIKE ?", `  a?_%\  `)
	f.And("id > ?", 9)
	const like = `%a?\_\%\\%`
	if !f.hasLike || f.condition != "(status = ?) AND (a LIKE ? OR b LIKE ?) AND (id > ?)" ||
		!slices.Equal(f.args, []any{"active", like, like, 9}) {
		t.Fatalf("条件或参数顺序错误: %+v", f)
	}
}

func TestIdentifierAndOrder(t *testing.T) {
	for _, column := range []string{"", "1id", "a.b", "a desc", "SELECT", "id,name", "id;", strings.Repeat("x", 65)} {
		if _, err := orderBy([]OrderClause{OrderAsc(column)}); err == nil {
			t.Errorf("unexpected column %q", column)
		}
		var f Filter
		if err := f.AndIDs(nil, column, []int64{1}); err == nil || f.condition != "" {
			t.Errorf("unexpected filter %q", column)
		}
	}
	if _, err := orderBy(nil); err == nil {
		t.Fatal("missing order")
	}
	got, err := orderBy([]OrderClause{OrderAsc("category"), OrderDesc("id")})
	if err != nil || got != " ORDER BY category ASC, id DESC" {
		t.Fatalf("got %q, %v", got, err)
	}
}
