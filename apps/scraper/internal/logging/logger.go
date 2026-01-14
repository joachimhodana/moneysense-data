package logging

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"log"
	"os"
	"sync"
	"time"
)

// JSONLLogger is the same structured logger that existed in main.go, moved
// verbatim into its own package for reuse. Behavior and JSON schema are
// preserved.
type JSONLLogger struct {
	mu   sync.Mutex
	f    *os.File
	gz   *gzip.Writer // nil if not compressed
	enc  *json.Encoder
}

func NewJSONLLogger(path string) (*JSONLLogger, error) {
	if path == "" {
		return nil, nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &JSONLLogger{f: f, enc: json.NewEncoder(f)}, nil
}

// NewCompressedJSONLLogger creates a JSONLLogger that writes gzip-compressed data.
// The file should have a .gz extension (e.g., "data.jsonl.gz").
func NewCompressedJSONLLogger(path string) (*JSONLLogger, error) {
	if path == "" {
		return nil, nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	gz := gzip.NewWriter(f)
	return &JSONLLogger{f: f, gz: gz, enc: json.NewEncoder(gz)}, nil
}

func (l *JSONLLogger) Close() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.gz != nil {
		_ = l.gz.Close()
	}
	_ = l.f.Close()
}

func (l *JSONLLogger) Log(typ string, data any) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	_ = l.enc.Encode(map[string]any{
		"type": typ,
		"ts":   time.Now().UTC().Format(time.RFC3339Nano),
		"data": data,
	})
}

type timeWriter struct {
	w io.Writer
}

func (tw timeWriter) Write(p []byte) (int, error) {
	ts := time.Now().UTC().Format(time.RFC3339Nano)
	buf := append([]byte(ts+" "), p...)
	return tw.w.Write(buf)
}

// NewLogger returns a stdlib logger that prefixes messages with UTC
// RFC3339Nano timestamps. It is intentionally minimal to avoid allocations in
// hot paths; stick to non-critical logging.
func NewLogger() *log.Logger {
	return log.New(timeWriter{w: os.Stdout}, "", 0)
}

// Base is a thin stdlib-based logger for non-hot-path lifecycle logging.
var Base = NewLogger()

func Info(msg string, kv ...any) {
	if len(kv) == 0 {
		Base.Println(msg)
		return
	}
	Base.Println(append([]any{msg}, kv...)...)
}

func Error(msg string, kv ...any) {
	if len(kv) == 0 {
		Base.Println("ERROR:", msg)
		return
	}
	Base.Println(append([]any{"ERROR:", msg}, kv...)...)
}
