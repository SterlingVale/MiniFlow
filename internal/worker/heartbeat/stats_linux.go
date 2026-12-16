//go:build linux

package heartbeat

import (
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
)

// readSystemStats 读取近似的 CPU% 与内存使用率（用于心跳负载展示，不追求精确）。
//   - CPU：/proc/loadavg 的 1 分钟负载 / CPU 核数 * 100，封顶 100
//   - 内存：/proc/meminfo 的 (MemTotal - MemAvailable) / MemTotal * 100
func readSystemStats() (cpuPercent, memPercent float64) {
	if raw, err := os.ReadFile("/proc/loadavg"); err == nil {
		fields := strings.Fields(string(raw))
		if len(fields) > 0 {
			if load, err := strconv.ParseFloat(fields[0], 64); err == nil {
				n := numCPU()
				if n <= 0 {
					n = 1
				}
				cpuPercent = math.Min(100, load/n*100)
			}
		}
	}
	if raw, err := os.ReadFile("/proc/meminfo"); err == nil {
		var total, avail float64
		for _, line := range strings.Split(string(raw), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			v, _ := strconv.ParseFloat(fields[1], 64)
			switch fields[0] {
			case "MemTotal:":
				total = v
			case "MemAvailable:":
				avail = v
			}
		}
		if total > 0 {
			memPercent = (total - avail) / total * 100
		}
	}
	return cpuPercent, memPercent
}

func numCPU() float64 { return float64(runtime.NumCPU()) }
