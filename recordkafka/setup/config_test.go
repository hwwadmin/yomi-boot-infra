package kafkarecord

import "testing"

func TestDestination(t *testing.T) {
	if (Options{}).destination() != "yomi.http.record" || (Options{Topic: " test "}).destination() != "test" {
		t.Fatal("记录目标默认值或名称裁剪错误")
	}
}
