package ids

import (
	"github.com/hwwadmin/yomi-boot-infra/snowflake"
	"github.com/hwwadmin/yomi-boot/capability"
)

var Primary = capability.Define[snowflake.Generator]("id.primary")
