//go:build !linux

package heartbeat

import "runtime"

func readSystemStats() (cpuPercent, memPercent float64) { return 0, 0 }

func numCPU() float64 { return float64(runtime.NumCPU()) }
