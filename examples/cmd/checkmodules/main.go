// Command checkmodules 从 Infra 根目录核对模块清单、测试导入和独立发布条件。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

func main() {
	log.SetFlags(0)
	release := flag.Bool("release", false, "使用各模块 go.mod 的正式依赖执行全量检查")
	flag.Parse()
	var work struct{ Use []struct{ DiskPath string } }
	if err := json.Unmarshal(run(".", "work", "edit", "-json"), &work); err != nil {
		log.Fatal(err)
	}
	listed := map[string]bool{}
	for _, m := range work.Use {
		path := filepath.ToSlash(filepath.Clean(m.DiskPath))
		listed[path] = true
	}
	dirs := map[string]bool{}
	if err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && path != "." && (strings.HasPrefix(entry.Name(), ".") || entry.Name() == "vendor" || entry.Name() == "testdata") {
			return filepath.SkipDir
		}
		if entry.Name() == "go.mod" {
			dirs[filepath.ToSlash(filepath.Dir(path))] = true
		}
		return nil
	}); err != nil {
		log.Fatal(err)
	}
	targets := map[string]bool{}
	for _, arg := range flag.Args() {
		targets[filepath.ToSlash(filepath.Clean(arg))] = true
	}
	modules := slices.Sorted(maps.Keys(dirs))
	if !maps.Equal(dirs, listed) || !maps.Equal(dirs, targets) {
		log.Fatalf("go.mod %v\ngo.work %v\nMakefile %v", modules, slices.Sorted(maps.Keys(listed)), slices.Sorted(maps.Keys(targets)))
	}
	checkBootVersion()
	checkTestImports(modules)
	checkSchedulerDependencies()
	fmt.Printf("已核对 %d 个模块及测试导入\n", len(modules))
	if !*release {
		return
	}
	if err := os.Setenv("GOWORK", "off"); err != nil {
		log.Fatal(err)
	}
	for _, dir := range modules {
		fmt.Println(dir)
		run(dir, "mod", "tidy", "-diff")
		run(dir, "vet", "./...")
		run(dir, "test", "-count=1", "./...")
	}
}

// 防止工作区覆盖已发布的 Boot 依赖。
func checkBootVersion() {
	const boot = "github.com/hwwadmin/yomi-boot"
	var mod struct {
		Version string
		Replace *struct{ Dir string }
	}
	if err := json.Unmarshal(run(".", "list", "-m", "-json", boot), &mod); err != nil {
		log.Fatal(err)
	}
	if mod.Version == "" || mod.Version == "v0.0.0" || mod.Replace != nil {
		log.Fatalf("%s 必须直接使用已发布版本，当前版本 %q，替换项 %v", boot, mod.Version, mod.Replace)
	}
}

// 调度包可独立使用，examples 不需要为依赖检查引入这些模块。
func checkSchedulerDependencies() {
	out := run(".", "list", "-deps", "./cronjob", "./roundrobin", "./distlock")
	for _, dep := range strings.Fields(string(out)) {
		if strings.HasPrefix(dep, "github.com/redis/go-redis/") || strings.HasPrefix(dep, "github.com/go-redsync/") {
			log.Fatalf("调度或锁接口引入了 %s", dep)
		}
	}
}

// 组合测试放在 examples，防止测试再次将具体适配器写入基础模块的 go.mod。
func checkTestImports(dirs []string) {
	const root = "github.com/hwwadmin/yomi-boot-infra/"
	args := []string{"list", "-f", "{{.Module.Path}} {{join .TestImports ` `}} {{join .XTestImports ` `}}"}
	for _, dir := range dirs {
		args = append(args, "./"+dir+"/...")
	}
	forbidden := map[string][]string{"event": {"eventkafka", "kafka"}, "httprecord": {"token", "recordkafka", "recordstream"}}
	for line := range strings.Lines(string(run(".", args...))) {
		fields := strings.Fields(line)
		mod := strings.TrimPrefix(fields[0], root)
		for _, dep := range fields[1:] {
			name, _, _ := strings.Cut(strings.TrimPrefix(dep, root), "/")
			if slices.Contains(forbidden[mod], name) || (mod == "event" && strings.HasPrefix(dep, "github.com/segmentio/kafka-go")) {
				log.Fatalf("%s 测试导入了 %s，请将组合测试放到 examples/integration", mod, dep)
			}
		}
	}
}

func run(dir string, args ...string) []byte {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		log.Fatalf("%s: go %s: %v\n%s", dir, strings.Join(args, " "), err, out)
	}
	return out
}
