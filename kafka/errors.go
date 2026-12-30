package kafka

import "github.com/hwwadmin/yomi-boot/errs"

var (
	// ErrConsumerManagerClosed 管理器已开始关闭，不再接受新消费者。
	ErrConsumerManagerClosed = errs.NewNoStack("kafka: 消费者管理器已关闭")

	// ErrTopicNotFound topic 不存在（DescribeTopic / DeleteTopic）
	ErrTopicNotFound = errs.NewNoStack("kafka: topic 不存在")

	// ErrTopicAlreadyExists topic 已存在（CreateTopic）
	ErrTopicAlreadyExists = errs.NewNoStack("kafka: topic 已存在")
)
