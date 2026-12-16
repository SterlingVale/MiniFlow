package runner

import (
	"strings"
	"sync"
)

// limitedBuffer 是线程安全的有界日志缓冲区：
// stdout/stderr 合并写入，只保留最后 maxBytes 字节，防止恶意任务输出撑爆内存。
type limitedBuffer struct {
	mu       sync.Mutex
	buf      []byte
	maxBytes int
	total    int64
}

func newLimitedBuffer(maxBytes int) *limitedBuffer {
	if maxBytes <= 0 {
		maxBytes = 64 * 1024
	}
	return &limitedBuffer{maxBytes: maxBytes}
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.total += int64(len(p))
	b.buf = append(b.buf, p...)
	if len(b.buf) > b.maxBytes {
		// 只保留尾部 maxBytes 字节
		b.buf = b.buf[len(b.buf)-b.maxBytes:]
	}
	return len(p), nil
}

// String 返回缓冲内容；若发生截断则在开头标注。
func (b *limitedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.buf) == 0 {
		return ""
	}
	var sb strings.Builder
	if b.total > int64(len(b.buf)) {
		sb.WriteString("[...log truncated, showing last bytes...]\n")
	}
	sb.Write(b.buf)
	return sb.String()
}
