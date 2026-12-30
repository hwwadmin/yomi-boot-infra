package streamrecord

import "testing"

func TestDestination(t *testing.T) {
	if (Options{}).destination() != "yomi.http.record" || (Options{Stream: " test "}).destination() != "test" {
		t.Fatal("记录目标默认值或名称裁剪错误")
	}
}
