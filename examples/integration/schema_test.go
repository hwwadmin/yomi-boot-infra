package integration_test

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Resolve the schema from the selected module version, including outside go.work.
func eventSchema(t *testing.T) string {
	t.Helper()
	dir, err := exec.CommandContext(t.Context(), "go", "list", "-f", "{{.Dir}}", "github.com/hwwadmin/yomi-boot-infra/event").Output()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Join(strings.TrimSpace(string(dir)), "sql", "mysql", "t_sys_event.sql")
}
