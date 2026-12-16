//go:build windows

package runner

import "os/exec"

// Windows 不是部署目标（生产运行在 Linux 容器中）。
// 这里提供最简实现以保证 `GOOS=windows go build ./...` 可编译通过。
func setProcGroup(cmd *exec.Cmd) {}

func killProcessGroup(cmd *exec.Cmd) {
	if cmd.Process == nil {
		return
	}
	_ = cmd.Process.Kill()
}
