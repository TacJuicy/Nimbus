package worker

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type sampler struct {
	cpu uint64
	at  time.Time
}

func newSampler() *sampler { return &sampler{cpu: cpuMicros(), at: time.Now()} }
func (s *sampler) usage() (float64, float64) {
	now := time.Now()
	cpu := cpuMicros()
	cores := 1.0
	slice, _ := os.ReadFile("/sys/fs/cgroup/cpu.max")
	parts := strings.Fields(string(slice))
	if len(parts) == 2 {
		quota, _ := strconv.ParseFloat(parts[0], 64)
		period, _ := strconv.ParseFloat(parts[1], 64)
		if quota > 0 && period > 0 {
			cores = quota / period
		}
	}
	utilization := 0.0
	if cpu >= s.cpu && now.After(s.at) {
		utilization = min(100, float64(cpu-s.cpu)/float64(now.Sub(s.at).Microseconds())/cores*100)
	}
	s.cpu, s.at = cpu, now
	memory, limit := number("/sys/fs/cgroup/memory.current"), number("/sys/fs/cgroup/memory.max")
	if limit == 0 {
		return utilization, 0
	}
	return utilization, min(100, float64(memory)/float64(limit)*100)
}
func cpuMicros() uint64 {
	body, _ := os.ReadFile("/sys/fs/cgroup/cpu.stat")
	fields := strings.Fields(string(body))
	for i := 0; i+1 < len(fields); i += 2 {
		if fields[i] == "usage_usec" {
			n, _ := strconv.ParseUint(fields[i+1], 10, 64)
			return n
		}
	}
	return 0
}
func number(path string) uint64 {
	body, _ := os.ReadFile(path)
	n, _ := strconv.ParseUint(strings.TrimSpace(string(body)), 10, 64)
	return n
}
