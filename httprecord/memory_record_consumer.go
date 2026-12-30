// Package httprecord 提供 HTTP 访问记录采集与处理能力
//
// @author zwei
package httprecord

import (
	"context"
	"fmt"
	"sync"

	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	"github.com/hwwadmin/yomi-boot/errs"
	"github.com/hwwadmin/yomi-boot/logger"
	"github.com/hwwadmin/yomi-boot/task"
	"github.com/hwwadmin/yomi-boot/traceid"
)

// MemoryRecordConsumerConfig 表示 HTTP 访问记录内存消费者参数
type MemoryRecordConsumerConfig struct {
	Workers int // Workers 是消费协程数
}

// StartMemoryRecordConsumer 启动 HTTP 访问记录内存队列消费者
// 业务 handler 返回 Retry 时记 Warn 后丢弃（内存队列无可靠重投）
func StartMemoryRecordConsumer(
	parentCtx context.Context,
	svc *MemoryHttpRecordService,
	cfg MemoryRecordConsumerConfig,
	handler accesslog.Handler,
) error {
	if svc == nil {
		return errs.New("HTTP 访问记录内存服务未初始化")
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}

	svc.consumerMu.Lock()
	defer svc.consumerMu.Unlock()
	if err := parentCtx.Err(); err != nil {
		return err
	}
	if err := svc.checkConsumer(cfg.Workers, handler); err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(parentCtx)
	svc.consumerCancel = cancel
	done := make(chan struct{})
	svc.consumerDone = done

	var wg sync.WaitGroup
	for i := range cfg.Workers {
		wg.Go(func() { svc.run(runCtx, i, handler) })
	}

	go func() {
		wg.Wait()
		cancel()
		// 旧消费者全部退出后才允许新一轮启动。
		svc.consumerMu.Lock()
		svc.consumerCancel = nil
		close(done)
		svc.consumerMu.Unlock()
	}()

	return nil
}

// Subscribe 由应用托管所有消费循环。排空只等待已接收的记录，任务退出由宿主统一等待。
func (svc *MemoryHttpRecordService) Subscribe(g task.Gate, workers int, handler accesslog.Handler) error {
	svc.consumerMu.Lock()
	defer svc.consumerMu.Unlock()
	if err := svc.checkConsumer(workers, handler); err != nil {
		return err
	}
	svc.drained = make(chan struct{})
	for i := range workers {
		if err := g.Serve(fmt.Sprintf("record-%d", i), func(w task.Work) error {
			// 放行后立刻停收时仍须处理已入队的记录。启动回滚由 Active 唤醒。
			if err := task.WaitReady(w.Active, g.Ready()); err != nil {
				return err
			}
			svc.run(w.Active, i, handler)
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// 持有 consumerMu 时调用。同一队列只能由独立消费者或托管任务中的一方消费。
func (svc *MemoryHttpRecordService) checkConsumer(workers int, handler accesslog.Handler) error {
	switch {
	case handler == nil:
		return errs.New("HTTP 访问记录消费处理函数不能为空")
	case workers <= 0:
		return errs.New("HTTP 访问记录内存消费协程数必须大于 0")
	case svc.sealed || svc.ctx == nil || svc.ctx.Err() != nil:
		return errs.New("HTTP 访问记录内存服务未启动或已关闭")
	case svc.consumerCancel != nil || svc.drained != nil:
		return errs.New("HTTP 访问记录内存消费者已启动")
	}
	return nil
}

func (svc *MemoryHttpRecordService) run(
	ctx context.Context,
	workerIndex int,
	handler accesslog.Handler,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-svc.ctx.Done():
			return
		default:
		}

		select {
		case <-ctx.Done():
			return
		case <-svc.ctx.Done():
			return
		case record, ok := <-svc.queue:
			if !ok {
				return
			}
			if record == nil {
				continue
			}
			svc.consumerMu.Lock()
			if svc.ctx.Err() != nil {
				svc.consumerMu.Unlock()
				return
			}
			svc.stats.Pending--
			svc.stats.Processing++
			svc.consumerMu.Unlock()

			success := invokeMemoryRecordHandler(ctx, workerIndex, record, handler)

			svc.consumerMu.Lock()
			svc.stats.Processing--
			if success {
				svc.stats.Succeeded++
			} else {
				svc.stats.Failed++
			}
			svc.notifyDrained()
			svc.consumerMu.Unlock()
		}
	}
}

// invokeMemoryRecordHandler 调用业务 handler 并统一处理 panic / Retry
func invokeMemoryRecordHandler(
	ctx context.Context,
	workerIndex int,
	record *accesslog.Record,
	handler accesslog.Handler,
) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			logger.Warn(ctx, "HTTP 访问记录内存消费 panic",
				"panic", r,
				"worker", workerIndex,
				traceid.Traceparent, record.TraceParent,
				"path", record.Path,
			)
		}
	}()

	result := handler(ctx, record)
	if result.Status == accesslog.Retry {
		logger.Warn(ctx, "HTTP 访问记录内存消费返回 Retry，已丢弃",
			"worker", workerIndex,
			traceid.Traceparent, record.TraceParent,
			"path", record.Path,
			"method", record.Method,
		)
	}
	return result.Status == accesslog.OK
}
