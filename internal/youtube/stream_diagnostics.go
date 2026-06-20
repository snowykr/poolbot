package youtube

import (
	"bytes"
	"io"
	"strings"
	"sync"
)

func (p *StreamPipe) stderrRaw(fallback error) string {
	if p == nil || p.stderrBuffer == nil {
		if fallback == nil {
			return ""
		}
		return fallback.Error()
	}
	if raw := p.stderrBuffer.String(); strings.TrimSpace(raw) != "" {
		return raw
	}
	if fallback == nil {
		return ""
	}
	return fallback.Error()
}

type streamDiagnosticBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *streamDiagnosticBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buffer.Len() < maxStreamDiagnosticBytes {
		remaining := maxStreamDiagnosticBytes - b.buffer.Len()
		_, _ = b.buffer.Write(data[:min(len(data), remaining)])
	}
	return len(data), nil
}

func (b *streamDiagnosticBuffer) String() string {
	if b == nil {
		return ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func drainStreamPipe(stderr io.Reader, diagnostics io.Writer, done chan<- struct{}) {
	defer close(done)
	if stderr == nil {
		return
	}
	if diagnostics == nil {
		_, _ = io.Copy(io.Discard, stderr)
		return
	}
	_, _ = io.Copy(io.MultiWriter(diagnostics, io.Discard), stderr)
}
