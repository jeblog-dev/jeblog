package sink

import (
	"context"
	"encoding/json"
	"io"
	"sync"

	"github.com/jeblog-dev/jeblog/internal/model"
)

// Stdout writes each record as one line of JSON, for a log collector such as
// Promtail, Alloy or Fluent Bit to pick up. jeblog's own diagnostics go to
// stderr, so stdout carries nothing but records.
type Stdout struct {
	mu sync.Mutex
	w  io.Writer
}

// NewStdout returns a sink writing to w.
func NewStdout(w io.Writer) *Stdout { return &Stdout{w: w} }

// Send implements Sink.
func (s *Stdout) Send(_ context.Context, rec *model.Record) error {
	line, err := json.Marshal(rec)
	if err != nil {
		return &PermanentError{Err: err}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.w.Write(append(line, '\n'))
	return err
}
