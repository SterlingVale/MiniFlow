//go:build unix

package runner

import (
	"os/exec"
	"syscall"
)

// setProcGroup 让子进程成为独立进程组的组长（pgid = pid）。
// 之后对 -pid 发送 SIGKILL 即可杀死整个进程树（含任务派生的孙子进程）。
func setProcGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// killProcessGroup 向整个进程组发送 SIGKILL（不可被捕获/忽略），确保卡死的任务一定被清理。
func killProcessGroup(cmd *exec.Cmd) {
	if cmd.Process == nil {
		return
	}
	pid := cmd.Process.Pid
	// 负 pid 表示向进程组发送信号
	if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil {
		// 兜底：直接杀主进程
		_ = cmd.Process.Kill()
	}
}
