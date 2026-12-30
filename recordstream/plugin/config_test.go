package streamrecord

import "testing"

func TestDestination(t *testing.T) {
	if (options{}).destination() != "yomi.http.record" || (options{Stream: " test "}).destination() != "test" {
		t.Fatal("记录目标默认值或名称裁剪错误")
	}
}
