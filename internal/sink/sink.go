// Package sink delivers records to their destinations.
package sink

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

// Sink is a destination for records. Send must be safe for concurrent use.
type Sink interface {
	Send(ctx context.Context, rec *model.Record) error
}

// RetryAfterError is returned by a sink that was told to slow down.
type RetryAfterError struct {
	After time.Duration
	Err   error
}

func (e *RetryAfterError) Error() string { return e.Err.Error() }
func (e *RetryAfterError) Unwrap() error { return e.Err }

// PermanentError is returned by a sink when retrying cannot help, for example
// because the destination rejected the credentials.
type PermanentError struct{ Err error }

func (e *PermanentError) Error() string { return e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

// Checker is a sink that can ask its destination, without delivering
// anything, whether it takes what the sink was configured with: a token, a
// key, a password. Check returns a PermanentError when the destination has
// said that it does not, and ErrUnchecked when the sink has no way of asking.
// Any other error means that there was no telling: the destination could not
// be reached, or answered something else.
type Checker interface {
	Check(ctx context.Context) error
}

// ErrUnchecked is returned by Check when nothing was asked.
var ErrUnchecked = errors.New("there is no asking without sending")

// Build creates the configured sinks, keyed by name.
func Build(cfg *config.Config, stdout io.Writer) (map[string]Sink, error) {
	out := make(map[string]Sink, len(cfg.Sinks))
	for _, s := range cfg.Sinks {
		switch s.Type {
		case config.SinkStdout:
			out[s.Name] = NewStdout(stdout)
		case config.SinkSlack:
			out[s.Name] = NewSlack(*s.Slack)
		case config.SinkEmail:
			out[s.Name] = NewEmail(*s.Email)
		case config.SinkOpsgenie:
			out[s.Name] = NewOpsgenie(*s.Opsgenie)
		case config.SinkJSM:
			out[s.Name] = NewJSM(*s.JSM)
		default:
			return nil, fmt.Errorf("sink %q: unknown type %q", s.Name, s.Type)
		}
	}
	return out, nil
}

const (
	// A successful response is parsed by the sink that asked for it, and Slack
	// answers chat.postMessage with the whole posted message, so it has to
	// arrive whole. The body of a failure is only quoted in the error.
	responseLimit  = 1 << 20
	errorBodyLimit = 4096
)

// post builds the request of an HTTP sink. An address or a credential that
// cannot be sent is refused here: it fails the same way on every attempt, and
// net/http reports it like a failure of the network, which is retried.
// Neither is quoted in the error, because both are secrets.
func post(ctx context.Context, what, target, authorization string, body []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil || (req.URL.Scheme != "https" && req.URL.Scheme != "http") || req.URL.Host == "" {
		return nil, &PermanentError{Err: errors.New(what + ": malformed URL")}
	}
	if authorization != "" {
		if strings.ContainsFunc(authorization, unicode.IsControl) {
			return nil, &PermanentError{Err: errors.New(what + ": the credential contains a line break or another control character")}
		}
		req.Header.Set("Authorization", authorization)
	}
	return req, nil
}

// do sends a JSON request and classifies the outcome, which is the same for
// every HTTP sink: 429 means slow down, 5xx means try again, any other
// failure will not get better by retrying. It returns the response body.
func do(client *http.Client, req *http.Request, what string) ([]byte, error) {
	status, after, data, err := exchange(client, req, what)
	switch {
	case err != nil:
		return nil, err
	case status == http.StatusTooManyRequests:
		return data, &RetryAfterError{After: after, Err: fmt.Errorf("%s: rate limited", what)}
	case status >= 500:
		return data, fmt.Errorf("%s: status %d", what, status)
	case status < 200 || status >= 300:
		return data, &PermanentError{Err: fmt.Errorf("%s: status %d: %s", what, status, strings.TrimSpace(string(data)))}
	}
	return data, nil
}

// exchange sends a request and returns the status of the response, how long
// it asks to wait before the next one, and its body.
func exchange(client *http.Client, req *http.Request, what string) (status int, after time.Duration, data []byte, err error) {
	resp, err := client.Do(req)
	if err != nil {
		// The address may be a secret (a Slack webhook), and *url.Error prints it.
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, 0, nil, fmt.Errorf("%s: %w", what, err)
	}
	defer resp.Body.Close()
	limit := int64(errorBodyLimit)
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		limit = responseLimit
	}
	data, _ = io.ReadAll(io.LimitReader(resp.Body, limit))

	after = 5 * time.Second
	if n, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && n > 0 {
		after = time.Duration(n) * time.Second
	}
	return resp.StatusCode, after, data, nil
}

// hint is what a message says after the record's own words when the record
// is of a kind that is usually nothing to act on: why, and how to be rid of
// such records. It is empty for a record without a hint.
func hint(rec *model.Record) string {
	if rec.Hint == nil {
		return ""
	}
	return fmt.Sprintf("Hint: %s To drop records like this one, add an entry with hints: [%s] to ignore.",
		rec.Hint.Text, rec.Hint.Name)
}

// summary is the one-line description of a record used as the subject of a
// mail and the message of an alert, e.g.
// "[prod] OOMKilled: shop/Deployment/checkout (app)".
func summary(rec *model.Record) string {
	s := orDefault(rec.Reason, "Crash") + ": " + subject(rec)
	if rec.Container != "" {
		s += " (" + rec.Container + ")"
	}
	if rec.Kind == model.KindLifecycle {
		s = lifecycleTitle(rec)
	}
	if rec.Cluster != "" {
		s = "[" + rec.Cluster + "] " + s
	}
	return s
}

// lifecycleTitle says in a few words what happened to jeblog itself, e.g.
// "jeblog started" or "jeblog replica started: jeblog-5d8f7c-x2x4q".
func lifecycleTitle(rec *model.Record) string {
	var what string
	switch rec.Reason {
	case model.ReasonServiceStarted:
		return "jeblog started"
	case model.ReasonServiceUpdated:
		return "jeblog updated"
	case model.ReasonReplicaStarted:
		what = "jeblog replica started"
	case model.ReasonReplicaStopping:
		what = "jeblog replica stopping"
	case model.ReasonRecordTakenOver:
		what = "jeblog replica took over a record"
	default:
		what = "jeblog " + rec.Reason
	}
	if rec.Pod != "" {
		what += ": " + rec.Pod
	}
	return what
}

// subject names what a record is about: the workload where it is known, with
// its namespace.
func subject(rec *model.Record) string {
	s := rec.Workload
	if s == "" {
		s = rec.Pod
	}
	if s == "" && rec.Event != nil {
		s = rec.Event.Object
	}
	if rec.Namespace != "" {
		return rec.Namespace + "/" + s
	}
	return s
}

func orDefault(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

// lastLines returns the last n lines of s.
func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// plainHead returns the beginning of s, at most n bytes, cut between characters.
func plainHead(s string, n int) string {
	if len(s) <= n {
		return s
	}
	const ellipsis = "…"
	n -= len(ellipsis)
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:max(n, 0)] + ellipsis
}

// plainTail returns the end of s, at most n bytes, cut between characters and,
// where there is one, at the start of a line.
func plainTail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	start := len(s) - n
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	if i := strings.IndexByte(s[start:], '\n'); i >= 0 && start+i+1 < len(s) {
		start += i + 1
	}
	return s[start:]
}
