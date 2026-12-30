package ids

import (
	"github.com/hwwadmin/yomi-boot-infra/snowflake"
	"github.com/hwwadmin/yomi-boot/plugin"
)

var Primary = plugin.Define[snowflake.Generator]("id.primary")
