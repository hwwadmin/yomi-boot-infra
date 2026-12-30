// 调度错误定义
//
// @author zwei

package cronjob

import "github.com/hwwadmin/yomi-boot/errs"

// ErrDuplicateJobName 同一进程内重复启动同名 Job
var ErrDuplicateJobName = errs.NewNoStack("cronjob: 同名 Job 已在运行")
