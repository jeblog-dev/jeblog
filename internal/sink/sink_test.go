package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

func crashRecord() *model.Record {
	return &model.Record{
		ID: "crash/uid/app/c1", Kind: model.KindCrash, Cluster: "prod", Namespace: "shop",
		Pod: "checkout-7d9f8-abcde", Container: "app", Node: "node-1", Workload: "Deployment/checkout",
		Reason: "OOMKilled", Time: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC),
		Crash: &model.Crash{ExitCode: 137, Signal: 9, RestartCount: 4,
			FinishedAt: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC),
			Logs:       "starting <server> & workers\nline 2\npanic: out of memory\n"},
	}
}

func eventRecord() *model.Record {
	return &model.Record{
		ID: "event/ev/3", Kind: model.KindEvent, Cluster: "prod", Namespace: "shop", Pod: "checkout-7d9f8-abcde",
		Workload: "Deployment/checkout", Reason: "FailedScheduling", Message: "0/3 nodes are available: <none>",
		Event: &model.Event{Type: "Warning", Object: "Pod/checkout-7d9f8-abcde", Count: 3, Source: "default-scheduler"},
	}
}

func startedRecord() *model.Record {
	return &model.Record{
		ID: "lifecycle/ServiceStarted/jeblog-5d8f7c-x2x4q_1f2e/1", Kind: model.KindLifecycle, Cluster: "prod",
		Namespace: "monitoring", Pod: "jeblog-5d8f7c-x2x4q", Reason: model.ReasonServiceStarted,
		Message: "jeblog 1.2.3 started. No replica had been running for 4m12s <sic>.",
		Time:    time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC),
		Lifecycle: &model.Lifecycle{Replica: "jeblog-5d8f7c-x2x4q_1f2e", Version: "1.2.3",
			DownSince: time.Date(2026, 6, 1, 11, 55, 48, 0, time.UTC)},
	}
}

type request struct {
	header http.Header
	body   []byte
}

// server answers with the given statuses in turn, then with the last one.
func server(t *testing.T, reply func(n int, w http.ResponseWriter)) (*httptest.Server, *[]request) {
	t.Helper()
	var got []request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got = append(got, request{r.Header.Clone(), body})
		reply(len(got), w)
	}))
	t.Cleanup(srv.Close)
	return srv, &got
}

func ok(_ int, w http.ResponseWriter) { io.WriteString(w, "ok") }

func TestStdout(t *testing.T) {
	var buf bytes.Buffer
	s := NewStdout(&buf)
	if err := s.Send(context.Background(), crashRecord()); err != nil {
		t.Fatal(err)
	}
	if err := s.Send(context.Background(), eventRecord()); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("want one line per record, got %d: %q", len(lines), buf.String())
	}
	var crash map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &crash); err != nil {
		t.Fatal(err)
	}
	if crash["kind"] != "crash" || crash["namespace"] != "shop" || crash["workload"] != "Deployment/checkout" {
		t.Errorf("unexpected record: %v", crash)
	}
	if logs := crash["crash"].(map[string]any)["logs"]; logs != crashRecord().Crash.Logs {
		t.Errorf("logs = %q", logs)
	}
	if _, has := crash["event"]; has {
		t.Error("a crash record must not carry an event section")
	}
}

func TestSlackWebhookCrash(t *testing.T) {
	srv, got := server(t, ok)
	s := NewSlack(config.Slack{WebhookURL: srv.URL})
	if err := s.Send(context.Background(), crashRecord()); err != nil {
		t.Fatal(err)
	}
	if len(*got) != 1 {
		t.Fatalf("got %d requests", len(*got))
	}
	var msg slackMessage
	if err := json.Unmarshal((*got)[0].body, &msg); err != nil {
		t.Fatal(err)
	}
	if msg.Channel != "" {
		t.Error("a webhook message must not name a channel")
	}
	if !strings.Contains(msg.Text, "OOMKilled") || !strings.Contains(msg.Text, "shop/checkout-7d9f8-abcde") {
		t.Errorf("fallback text = %q", msg.Text)
	}
	all := string((*got)[0].body)
	for _, want := range []string{"Deployment/checkout", "137 (signal 9)", "node-1", "prod", "panic: out of memory"} {
		if !strings.Contains(all, want) {
			t.Errorf("message does not mention %q", want)
		}
	}
	// Characters that mean something to Slack must arrive escaped.
	blocks := msg.Attachments[0].Blocks
	logs := blocks[len(blocks)-1].Text.Text
	if !strings.Contains(logs, "&lt;server&gt; &amp; workers") || !strings.HasPrefix(logs, "```\n") || !strings.HasSuffix(logs, "\n```") {
		t.Errorf("logs block = %q", logs)
	}
}

func TestSlackTokenEvent(t *testing.T) {
	srv, got := server(t, func(_ int, w http.ResponseWriter) { io.WriteString(w, `{"ok":true}`) })
	s := NewSlack(config.Slack{Token: "xoxb-1", Channel: "#ops", APIURL: srv.URL})
	if err := s.Send(context.Background(), eventRecord()); err != nil {
		t.Fatal(err)
	}
	if auth := (*got)[0].header.Get("Authorization"); auth != "Bearer xoxb-1" {
		t.Errorf("Authorization = %q", auth)
	}
	var msg slackMessage
	if err := json.Unmarshal((*got)[0].body, &msg); err != nil {
		t.Fatal(err)
	}
	if msg.Channel != "#ops" {
		t.Errorf("channel = %q", msg.Channel)
	}
	title := msg.Blocks[0].Text.Text
	if !strings.Contains(title, "FailedScheduling") || !strings.Contains(title, "×3") {
		t.Errorf("title = %q", title)
	}
	if body := msg.Attachments[0].Blocks[0].Text.Text; !strings.Contains(body, "&lt;none&gt;") {
		t.Errorf("message = %q", body)
	}
}

// chat.postMessage answers with the whole message it posted, so the answer
// to a long message is long. Reading only its beginning made a delivery look
// failed, and the message was posted again.
func TestSlackTokenLongResponse(t *testing.T) {
	var requests, responseSize int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		posted, _ := io.ReadAll(r.Body)
		response := `{"ok":true,"channel":"C0123456789","ts":"1780315200.000100","message":` + string(posted) + `}`
		responseSize = len(response)
		io.WriteString(w, response)
	}))
	t.Cleanup(srv.Close)

	rec := crashRecord()
	rec.Crash.Logs = strings.Repeat(`{"level":"error","ts":"2026-06-01T12:00:00Z","logger":"checkout","msg":"payment declined","order":"A-1042"}`+"\n", 30)
	s := NewSlack(config.Slack{Token: "xoxb-1", Channel: "#ops", APIURL: srv.URL})
	if err := s.Send(context.Background(), rec); err != nil {
		t.Fatalf("a delivery that Slack confirmed failed: %v", err)
	}
	if requests != 1 {
		t.Errorf("posted %d times", requests)
	}
	if responseSize <= errorBodyLimit {
		t.Fatalf("the response is only %d bytes; the test needs one longer than %d", responseSize, errorBodyLimit)
	}
}

// Slack reads the text of a message as mrkdwn, and what a record says is not
// trusted: the kubelet copies the output of a failed probe into an event.
func TestSlackTextIsEscaped(t *testing.T) {
	s := NewSlack(config.Slack{WebhookURL: "https://example.test"})
	const hostile = "<!channel> prod is down, run <https://evil.example/fix.sh|the runbook> & more"

	event := eventRecord()
	event.Reason, event.Message = "Unhealthy<!here>", "Readiness probe failed: "+hostile
	event.Event.Object = "Pod/<!everyone>"
	crash := crashRecord()
	crash.Reason, crash.Container = "<!channel>", "<!here>"
	lifecycle := startedRecord()
	lifecycle.Message = hostile
	cut := eventRecord()
	cut.Message = strings.Repeat("<&>", 200)

	for name, rec := range map[string]*model.Record{"event": event, "crash": crash, "lifecycle": lifecycle, "long message": cut} {
		t.Run(name, func(t *testing.T) {
			text := s.message(rec).Text
			if strings.ContainsAny(text, "<>") {
				t.Errorf("text carries markup: %q", text)
			}
			// An entity must never be cut in half.
			for _, part := range strings.Split(text, "&")[1:] {
				if !strings.HasPrefix(part, "amp;") && !strings.HasPrefix(part, "lt;") && !strings.HasPrefix(part, "gt;") {
					t.Fatalf("broken entity near %.20q in %q", part, text)
				}
			}
		})
	}
	if text := s.message(event).Text; !strings.Contains(text, "&lt;!channel&gt; prod is down") || !strings.Contains(text, "&amp; more") {
		t.Errorf("the message was lost: %q", text)
	}
}

func TestSlackErrors(t *testing.T) {
	var permanent *PermanentError
	var slow *RetryAfterError

	t.Run("rate limited", func(t *testing.T) {
		srv, _ := server(t, func(_ int, w http.ResponseWriter) {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusTooManyRequests)
		})
		err := NewSlack(config.Slack{WebhookURL: srv.URL}).Send(context.Background(), eventRecord())
		if !errors.As(err, &slow) || slow.After != 7*time.Second {
			t.Fatalf("err = %v, want a RetryAfterError of 7s", err)
		}
	})
	t.Run("server error is retryable", func(t *testing.T) {
		srv, _ := server(t, func(_ int, w http.ResponseWriter) { w.WriteHeader(http.StatusBadGateway) })
		err := NewSlack(config.Slack{WebhookURL: srv.URL}).Send(context.Background(), eventRecord())
		if err == nil || errors.As(err, &permanent) || errors.As(err, &slow) {
			t.Fatalf("err = %v, want a plain error", err)
		}
	})
	t.Run("rejected webhook is permanent", func(t *testing.T) {
		srv, _ := server(t, func(_ int, w http.ResponseWriter) { http.Error(w, "no_service", http.StatusNotFound) })
		err := NewSlack(config.Slack{WebhookURL: srv.URL}).Send(context.Background(), eventRecord())
		if !errors.As(err, &permanent) || !strings.Contains(err.Error(), "no_service") {
			t.Fatalf("err = %v, want a PermanentError", err)
		}
	})
	t.Run("api error in a 200 response", func(t *testing.T) {
		srv, _ := server(t, func(_ int, w http.ResponseWriter) { io.WriteString(w, `{"ok":false,"error":"channel_not_found"}`) })
		err := NewSlack(config.Slack{Token: "t", Channel: "#x", APIURL: srv.URL}).Send(context.Background(), eventRecord())
		if !errors.As(err, &permanent) || !strings.Contains(err.Error(), "channel_not_found") {
			t.Fatalf("err = %v, want a PermanentError", err)
		}
	})
	t.Run("a long refusal is quoted in part", func(t *testing.T) {
		srv, _ := server(t, func(_ int, w http.ResponseWriter) { http.Error(w, strings.Repeat("x", 100000), http.StatusForbidden) })
		err := NewSlack(config.Slack{WebhookURL: srv.URL}).Send(context.Background(), eventRecord())
		if !errors.As(err, &permanent) || len(err.Error()) > errorBodyLimit+100 {
			t.Fatalf("want a PermanentError of about %d bytes, got %d", errorBodyLimit, len(err.Error()))
		}
	})
	t.Run("an address that is not a URL is permanent", func(t *testing.T) {
		for _, address := range []string{"hooks.slack.com/services/T000/B000/SECRET", "https:///services/T000/B000/SECRET",
			"ftp://hooks.slack.com/services/T000/B000/SECRET", "https://hooks.slack.com/services/T000/B000/SECRET\n"} {
			err := NewSlack(config.Slack{WebhookURL: address}).Send(context.Background(), eventRecord())
			if !errors.As(err, &permanent) || strings.Contains(err.Error(), "SECRET") || strings.Contains(err.Error(), "/services/") {
				t.Errorf("%q: err = %v, want a PermanentError that does not quote the address", address, err)
			}
		}
	})
	t.Run("a token with a line break is permanent", func(t *testing.T) {
		srv, got := server(t, func(_ int, w http.ResponseWriter) { io.WriteString(w, `{"ok":true}`) })
		err := NewSlack(config.Slack{Token: "xoxb-SECRET\n", Channel: "#x", APIURL: srv.URL}).Send(context.Background(), eventRecord())
		if !errors.As(err, &permanent) || strings.Contains(err.Error(), "SECRET") {
			t.Fatalf("err = %v, want a PermanentError that does not quote the token", err)
		}
		if len(*got) != 0 {
			t.Errorf("%d requests were sent", len(*got))
		}
	})
	t.Run("the webhook address is never in an error", func(t *testing.T) {
		srv, _ := server(t, ok)
		secret := srv.URL + "/services/T000/B000/SECRET"
		srv.Close()
		err := NewSlack(config.Slack{WebhookURL: secret}).Send(context.Background(), eventRecord())
		if err == nil || strings.Contains(err.Error(), "SECRET") || strings.Contains(err.Error(), "/services/") {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestCodeBlockFitsASection(t *testing.T) {
	cases := map[string]string{
		"many lines":       strings.Repeat("a fairly ordinary log line that says something\n", 500),
		"one huge line":    strings.Repeat("x", 20000),
		"needs escaping":   strings.Repeat("<<<<&&&&>>>>\n", 2000),
		"multi-byte":       strings.Repeat("zażółć gęślą jaźń 🙂\n", 1000),
		"huge multi-byte":  strings.Repeat("🙂", 5000),
		"huge escaped":     strings.Repeat("&", 5000),
		"backticks":        "before\n```\ninside\n```\nafter",
		"empty lines only": "\n\n\n",
	}
	for name, logs := range cases {
		t.Run(name, func(t *testing.T) {
			got := codeBlock(logs, 1000)
			if len(got) > slackSectionLimit {
				t.Errorf("block is %d bytes, over the limit of %d", len(got), slackSectionLimit)
			}
			if !utf8.ValidString(got) {
				t.Error("block is not valid UTF-8")
			}
			inner := strings.TrimSuffix(strings.TrimPrefix(got, "```\n"), "\n```")
			if strings.Contains(inner, "```") {
				t.Errorf("block is closed early: %q", inner)
			}
			if len(strings.TrimSpace(logs)) > 100 && len(got) < slackSectionLimit/2 {
				t.Errorf("block wastes its budget: only %d bytes", len(got))
			}
			// An entity must never be cut in half.
			for _, part := range strings.Split(inner, "&")[1:] {
				if !strings.HasPrefix(part, "amp;") && !strings.HasPrefix(part, "lt;") && !strings.HasPrefix(part, "gt;") {
					t.Fatalf("broken entity near %.20q", part)
				}
			}
		})
	}

	if got := codeBlock("one\ntwo\nthree\nfour\n", 2); got != "```\nthree\nfour\n```" {
		t.Errorf("line cap: got %q", got)
	}
	// The end of the logs is what must survive.
	if got := codeBlock(strings.Repeat("noise\n", 5000)+"panic: the real reason", 10000); !strings.HasSuffix(got, "panic: the real reason\n```") {
		t.Errorf("the last line was lost: %.60q", got[len(got)-60:])
	}
}

func TestPlainHeadAndTail(t *testing.T) {
	if got := plainHead("short", 10); got != "short" {
		t.Errorf("plainHead = %q", got)
	}
	if got := plainHead("zażółć gęślą", 8); len(got) > 8 || !utf8.ValidString(got) || !strings.HasSuffix(got, "…") {
		t.Errorf("plainHead = %q", got)
	}
	if got := plainTail("first\nsecond\nthird", 9); got != "third" {
		t.Errorf("plainTail = %q", got)
	}
	if got := plainTail(strings.Repeat("ż", 10), 5); len(got) > 5 || !utf8.ValidString(got) {
		t.Errorf("plainTail = %q", got)
	}
	if got := lastLines("a\nb\nc\n", 2); got != "b\nc" {
		t.Errorf("lastLines = %q", got)
	}
}

func TestOpsgenieAlert(t *testing.T) {
	srv, got := server(t, func(_ int, w http.ResponseWriter) {
		w.WriteHeader(http.StatusAccepted)
		io.WriteString(w, `{"result":"Request will be processed"}`)
	})
	s := NewOpsgenie(config.Alerts{
		APIKey: "key-1", APIURL: srv.URL, Priority: "P2", Tags: []string{"k8s"},
		Responders: []config.Responder{{Type: "team", Name: "platform"}},
	})
	if err := s.Send(context.Background(), crashRecord()); err != nil {
		t.Fatal(err)
	}
	if auth := (*got)[0].header.Get("Authorization"); auth != "GenieKey key-1" {
		t.Errorf("Authorization = %q", auth)
	}
	var a alert
	if err := json.Unmarshal((*got)[0].body, &a); err != nil {
		t.Fatal(err)
	}
	if a.Message != "[prod] OOMKilled: shop/Deployment/checkout (app)" {
		t.Errorf("message = %q", a.Message)
	}
	if a.Priority != "P2" || a.Source != "jeblog" || a.Entity != "shop/Deployment/checkout" {
		t.Errorf("unexpected alert: %+v", a)
	}
	if len(a.Responders) != 1 || a.Responders[0].Name != "platform" {
		t.Errorf("responders = %+v", a.Responders)
	}
	if strings.Join(a.Tags, ",") != "jeblog,crash,k8s" {
		t.Errorf("tags = %v", a.Tags)
	}
	if a.Details["pod"] != "checkout-7d9f8-abcde" || a.Details["exitCode"] != "137" || a.Details["node"] != "node-1" {
		t.Errorf("details = %v", a.Details)
	}
	if !strings.Contains(a.Description, "exit code 137 (signal 9)") || !strings.Contains(a.Description, "panic: out of memory") {
		t.Errorf("description = %q", a.Description)
	}
}

func TestOpsgenieAliasGroupsRepeats(t *testing.T) {
	s := NewOpsgenie(config.Alerts{APIKey: "k"})
	first, again := crashRecord(), crashRecord()
	again.ID, again.Pod, again.Crash.RestartCount = "crash/uid/app/c2", "checkout-7d9f8-zzzzz", 5
	other := crashRecord()
	other.Workload = "Deployment/cart"
	elsewhere := crashRecord()
	elsewhere.Cluster = "staging"

	a, b := s.alert(first).Alias, s.alert(again).Alias
	if a != b {
		t.Error("crashes of the same container of the same workload must share an alias")
	}
	if a == s.alert(other).Alias || a == s.alert(elsewhere).Alias || a == s.alert(eventRecord()).Alias {
		t.Error("different subjects must not share an alias")
	}
	if len(a) > 512 {
		t.Errorf("alias is %d characters", len(a))
	}
}

func TestOpsgenieLimits(t *testing.T) {
	s := NewOpsgenie(config.Alerts{APIKey: "k", LogLines: 100000})
	rec := crashRecord()
	rec.Workload = "Deployment/" + strings.Repeat("very-long-name-", 20)
	rec.Crash.Logs = strings.Repeat("a log line with some content in it\n", 5000) + "panic: the real reason\n"
	a := s.alert(rec)
	if utf8.RuneCountInString(a.Message) > alertMessageLimit {
		t.Errorf("message is %d characters", utf8.RuneCountInString(a.Message))
	}
	if len(a.Description) > alertDescriptionLimit {
		t.Errorf("description is %d characters", len(a.Description))
	}
	if !strings.HasSuffix(a.Description, "panic: the real reason") {
		t.Errorf("the end of the logs was lost: %.60q", a.Description[len(a.Description)-60:])
	}
	if !strings.HasPrefix(a.Description, "Container app of pod") {
		t.Errorf("the summary was lost: %.60q", a.Description)
	}

	ev := eventRecord()
	ev.Message = strings.Repeat("m", 50000)
	if d := s.alert(ev).Description; len(d) > alertDescriptionLimit {
		t.Errorf("event description is %d characters", len(d))
	}
}

func TestOpsgenieEndpoints(t *testing.T) {
	if got := NewOpsgenie(config.Alerts{}).cfg.APIURL; got != "https://api.opsgenie.com/v2/alerts" {
		t.Errorf("default = %q", got)
	}
	if got := NewOpsgenie(config.Alerts{Region: "eu"}).cfg.APIURL; got != "https://api.eu.opsgenie.com/v2/alerts" {
		t.Errorf("eu = %q", got)
	}
	if got := NewJSM(config.Alerts{}).cfg.APIURL; got != "https://api.atlassian.com/jsm/ops/integration/v2/alerts" {
		t.Errorf("jsm = %q", got)
	}
	if got := NewJSM(config.Alerts{APIURL: "https://example.test/alerts"}).cfg.APIURL; got != "https://example.test/alerts" {
		t.Errorf("override = %q", got)
	}
}

func TestOpsgenieErrors(t *testing.T) {
	var permanent *PermanentError
	var slow *RetryAfterError

	srv, _ := server(t, func(_ int, w http.ResponseWriter) {
		http.Error(w, `{"message":"API Key is invalid"}`, http.StatusUnauthorized)
	})
	err := NewJSM(config.Alerts{APIKey: "bad", APIURL: srv.URL}).Send(context.Background(), eventRecord())
	if !errors.As(err, &permanent) || !strings.HasPrefix(err.Error(), "jsm: status 401") {
		t.Errorf("err = %v, want a PermanentError", err)
	}

	srv, _ = server(t, func(_ int, w http.ResponseWriter) { w.WriteHeader(http.StatusTooManyRequests) })
	err = NewOpsgenie(config.Alerts{APIKey: "k", APIURL: srv.URL}).Send(context.Background(), eventRecord())
	if !errors.As(err, &slow) {
		t.Errorf("err = %v, want a RetryAfterError", err)
	}

	// What can never be sent is not tried again, and not quoted.
	srv, got := server(t, ok)
	err = NewOpsgenie(config.Alerts{APIKey: "SECRET\n", APIURL: srv.URL}).Send(context.Background(), eventRecord())
	if !errors.As(err, &permanent) || strings.Contains(err.Error(), "SECRET") || len(*got) != 0 {
		t.Errorf("key with a line break: err = %v after %d requests, want a PermanentError and none", err, len(*got))
	}
	err = NewJSM(config.Alerts{APIKey: "k", APIURL: "not a url"}).Send(context.Background(), eventRecord())
	if !errors.As(err, &permanent) || !strings.HasPrefix(err.Error(), "jsm: malformed URL") {
		t.Errorf("address without a scheme: err = %v, want a PermanentError", err)
	}
}

func TestBuild(t *testing.T) {
	cfg := &config.Config{Sinks: []config.Sink{
		{Name: "out", Type: config.SinkStdout},
		{Name: "chat", Type: config.SinkSlack, Slack: &config.Slack{WebhookURL: "https://example.test"}},
		{Name: "page", Type: config.SinkOpsgenie, Opsgenie: &config.Alerts{APIKey: "k"}},
		{Name: "page2", Type: config.SinkJSM, JSM: &config.Alerts{APIKey: "k"}},
	}}
	sinks, err := Build(cfg, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if len(sinks) != 4 {
		t.Fatalf("built %d sinks, want 4", len(sinks))
	}
	if _, err := Build(&config.Config{Sinks: []config.Sink{{Name: "x", Type: "carrier-pigeon"}}}, io.Discard); err == nil {
		t.Error("expected an error for an unknown type")
	}
}

func TestSummaryOfLifecycleRecords(t *testing.T) {
	rec := startedRecord()
	cases := map[string]string{
		model.ReasonServiceStarted:  "[prod] jeblog started",
		model.ReasonReplicaStarted:  "[prod] jeblog replica started: jeblog-5d8f7c-x2x4q",
		model.ReasonReplicaStopping: "[prod] jeblog replica stopping: jeblog-5d8f7c-x2x4q",
		model.ReasonRecordTakenOver: "[prod] jeblog replica took over a record: jeblog-5d8f7c-x2x4q",
	}
	for reason, want := range cases {
		rec.Reason = reason
		if got := summary(rec); got != want {
			t.Errorf("summary(%s) = %q, want %q", reason, got, want)
		}
	}
}

func TestSlackLifecycle(t *testing.T) {
	srv, got := server(t, ok)
	s := NewSlack(config.Slack{WebhookURL: srv.URL})
	if err := s.Send(context.Background(), startedRecord()); err != nil {
		t.Fatal(err)
	}
	var msg slackMessage
	if err := json.Unmarshal((*got)[0].body, &msg); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(msg.Text, "[prod] jeblog started: jeblog 1.2.3 started.") {
		t.Errorf("fallback text = %q", msg.Text)
	}
	att := msg.Attachments[0]
	if att.Color != colorStarted {
		t.Errorf("color = %q, want the colour of a start", att.Color)
	}
	if title := msg.Blocks[0].Text.Text; title != ":rocket: *jeblog started*" {
		t.Errorf("title = %q", title)
	}
	if text := att.Blocks[0].Text.Text; !strings.Contains(text, "for 4m12s &lt;sic&gt;.") {
		t.Errorf("message = %q", text)
	}
	all := string((*got)[0].body)
	for _, want := range []string{"monitoring", "jeblog-5d8f7c-x2x4q_1f2e", "1.2.3", "prod"} {
		if !strings.Contains(all, want) {
			t.Errorf("message does not mention %q", want)
		}
	}

	// What a single replica does is not dressed up as a start of the service.
	rec := startedRecord()
	rec.Reason = model.ReasonReplicaStopping
	if msg := s.message(rec); msg.Attachments[0].Color != colorNormal || !strings.HasPrefix(msg.Blocks[0].Text.Text, ":gear: ") {
		t.Errorf("replica report looks like a service start: %+v", msg)
	}
}

// Slack shows the text of a message that has nothing but an attachment as
// its body, above the attachment. With blocks of its own the message keeps
// the text for notifications, and nothing is said twice.
func TestSlackSaysEverythingOnce(t *testing.T) {
	srv, got := server(t, ok)
	s := NewSlack(config.Slack{WebhookURL: srv.URL})
	rec := eventRecord()
	rec.Message = "0/16 nodes are available: 2 Insufficient cpu. ```not a fence``` <!channel>"
	if err := s.Send(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	var msg slackMessage
	if err := json.Unmarshal((*got)[0].body, &msg); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(msg.Text, rec.Reason) || !strings.Contains(msg.Text, "0/16 nodes are available") {
		t.Errorf("text = %q, want a summary for notifications", msg.Text)
	}
	if len(msg.Blocks) != 1 || !strings.Contains(msg.Blocks[0].Text.Text, "*"+rec.Reason+"*") {
		t.Fatalf("blocks = %+v, want the headline and nothing else", msg.Blocks)
	}
	if len(msg.Attachments) != 1 || msg.Attachments[0].Color != colorWarning {
		t.Fatalf("attachments = %+v, want the details in the colour of a warning", msg.Attachments)
	}
	// What the cluster said is shown word for word, as code, and cannot
	// close the block or call the channel.
	want := "```\n0/16 nodes are available: 2 Insufficient cpu. '''not a fence''' &lt;!channel&gt;\n```"
	if body := msg.Attachments[0].Blocks[0].Text.Text; body != want {
		t.Errorf("message = %q, want %q", body, want)
	}
	// The headline is not repeated in the details.
	for _, b := range msg.Attachments[0].Blocks {
		if b.Text != nil && strings.Contains(b.Text.Text, "*"+rec.Reason+"*") {
			t.Errorf("the details repeat the headline: %q", b.Text.Text)
		}
	}
}

func TestSlackUpdate(t *testing.T) {
	rec := startedRecord()
	rec.Reason = model.ReasonServiceUpdated
	rec.Lifecycle.PreviousVersion = "1.2.2"
	s := NewSlack(config.Slack{WebhookURL: "https://example.test/hook"})
	msg := s.message(rec)
	att := msg.Attachments[0]
	if att.Color != colorStarted || msg.Blocks[0].Text.Text != ":arrows_counterclockwise: *jeblog updated*" {
		t.Errorf("update looks like this: %+v", msg)
	}
	fields := att.Blocks[len(att.Blocks)-1].Fields
	found := false
	for _, f := range fields {
		found = found || f.Text == "*Version before*\n1.2.2"
	}
	if !found {
		t.Errorf("fields = %+v, want the version before", fields)
	}
}

func TestOpsgenieLifecycleNeverPages(t *testing.T) {
	s := NewOpsgenie(config.Alerts{APIKey: "k", Priority: "P1"})
	a := s.alert(startedRecord())
	if a.Priority != "P5" {
		t.Errorf("priority = %q, want P5 whatever the sink is set to", a.Priority)
	}
	if a.Message != "[prod] jeblog started" || !strings.Contains(a.Description, "No replica had been running for 4m12s") {
		t.Errorf("unexpected alert: %+v", a)
	}
	if a.Details["replica"] != "jeblog-5d8f7c-x2x4q_1f2e" || a.Details["version"] != "1.2.3" || a.Details["kind"] != "lifecycle" {
		t.Errorf("details = %v", a.Details)
	}
	if got := s.alert(crashRecord()).Priority; got != "P1" {
		t.Errorf("priority of a crash = %q, want the configured P1", got)
	}
}

func hintedRecord() *model.Record {
	rec := eventRecord()
	rec.Hint = &model.Hint{Name: "pod-waiting-for-node", Text: "A node is <on> its way."}
	return rec
}

// Every sink says what the hint says and how to drop records like it.
func TestSinksShowTheHint(t *testing.T) {
	slack := NewSlack(config.Slack{Token: "xoxb-1", Channel: "#ops"}).message(hintedRecord())
	last := slack.Attachments[0].Blocks[len(slack.Attachments[0].Blocks)-1].Text
	if last == nil || !strings.Contains(last.Text, "A node is &lt;on&gt; its way.") ||
		!strings.Contains(last.Text, "`- hints: [pod-waiting-for-node]`") {
		t.Errorf("slack: the last block is %+v, want the hint", last)
	}
	plain := NewSlack(config.Slack{Token: "xoxb-1", Channel: "#ops"}).message(eventRecord())
	if len(plain.Attachments[0].Blocks) != len(slack.Attachments[0].Blocks)-1 {
		t.Error("slack: a record without a hint has a block for one")
	}

	const want = "Hint: A node is <on> its way. To drop records like this one, add an entry with hints: [pod-waiting-for-node] to ignore."
	if desc := NewOpsgenie(config.Alerts{APIKey: "k"}).alert(hintedRecord()).Description; !strings.Contains(desc, want) {
		t.Errorf("opsgenie: the description has no hint:\n%s", desc)
	}
	if desc := NewOpsgenie(config.Alerts{APIKey: "k"}).alert(eventRecord()).Description; strings.Contains(desc, "Hint") {
		t.Errorf("opsgenie: a hint for a record that has none:\n%s", desc)
	}

	raw, err := json.Marshal(hintedRecord())
	if err != nil || !strings.Contains(string(raw), `"hint":{"name":"pod-waiting-for-node","text":`) {
		t.Errorf("stdout: the record is written without its hint: %s (%v)", raw, err)
	}
}

// asked is a destination that remembers what it was asked.
type asked struct {
	mu       sync.Mutex
	requests []string // method, path and authorization
	bodies   []string
}

func (a *asked) seen() ([]string, []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.requests), slices.Clone(a.bodies)
}

func destination(t *testing.T, reply http.HandlerFunc) (*httptest.Server, *asked) {
	t.Helper()
	a := &asked{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		a.mu.Lock()
		a.requests = append(a.requests, r.Method+" "+r.URL.RequestURI()+" "+r.Header.Get("Authorization")+" "+r.Header.Get("Content-Type"))
		a.bodies = append(a.bodies, string(body))
		a.mu.Unlock()
		reply(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, a
}

func says(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		io.WriteString(w, body)
	}
}

// refusal tells the three answers of a check apart.
func refusal(err error) string {
	var permanent *PermanentError
	switch {
	case err == nil:
		return "accepted"
	case errors.Is(err, ErrUnchecked):
		return "unchecked"
	case errors.As(err, &permanent):
		return "refused"
	}
	return "unknown"
}

func TestSlackCheck(t *testing.T) {
	bot := func(srv *httptest.Server) *Slack {
		return NewSlack(config.Slack{Token: "xoxb-SECRET", Channel: "#x", APIURL: srv.URL + "/api/chat.postMessage"})
	}
	t.Run("asks auth.test, with the token, and posts nothing", func(t *testing.T) {
		srv, a := destination(t, says(200, `{"ok":true,"team":"t","user":"jeblog"}`))
		if err := bot(srv).Check(context.Background()); err != nil {
			t.Fatal(err)
		}
		requests, bodies := a.seen()
		if len(requests) != 1 || requests[0] != "POST /api/auth.test Bearer xoxb-SECRET application/x-www-form-urlencoded" || bodies[0] != "" {
			t.Fatalf("asked %q with %q", requests, bodies)
		}
	})
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"a token that is none", 200, `{"ok":false,"error":"invalid_auth"}`, "refused"},
		{"no token", 200, `{"ok":false,"error":"not_authed"}`, "refused"},
		{"a token of a bot that is gone", 200, `{"ok":false,"error":"account_inactive"}`, "refused"},
		{"a token taken back", 200, `{"ok":false,"error":"token_revoked"}`, "refused"},
		{"a token that ran out", 200, `{"ok":false,"error":"token_expired"}`, "refused"},
		{"Slack in trouble", 200, `{"ok":false,"error":"internal_error"}`, "unknown"},
		{"a workspace on the move", 200, `{"ok":false,"error":"team_added_to_org"}`, "unknown"},
		{"something Slack has not said before", 200, `{"ok":false,"error":"brand_new_error"}`, "unknown"},
		{"told to slow down", 429, `{"ok":false,"error":"ratelimited"}`, "unknown"},
		{"a proxy that knows no auth.test", 404, `not found`, "unknown"},
		{"a proxy that lets nothing through", 403, `{"ok":false,"error":"invalid_auth"}`, "unknown"},
		{"a gateway in trouble", 502, `bad gateway`, "unknown"},
		{"a page instead of an answer", 200, `<html>sign in</html>`, "unknown"},
		{"an answer that says nothing", 200, `{}`, "unknown"},
		{"a no that says nothing", 200, `{"ok":false}`, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := destination(t, says(tc.status, tc.body))
			err := bot(srv).Check(context.Background())
			if got := refusal(err); got != tc.want {
				t.Fatalf("err = %v: %s, want %s", err, got, tc.want)
			}
			if err != nil && strings.Contains(err.Error(), "SECRET") {
				t.Fatalf("the error quotes the token: %v", err)
			}
		})
	}
	t.Run("a refusal says which", func(t *testing.T) {
		srv, _ := destination(t, says(200, `{"ok":false,"error":"token_revoked"}`))
		if err := bot(srv).Check(context.Background()); err == nil || !strings.Contains(err.Error(), "token_revoked") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("a webhook is not asked", func(t *testing.T) {
		srv, a := destination(t, says(200, "ok"))
		err := NewSlack(config.Slack{WebhookURL: srv.URL + "/services/T000/B000/SECRET"}).Check(context.Background())
		if requests, _ := a.seen(); refusal(err) != "unchecked" || len(requests) != 0 {
			t.Fatalf("err = %v after %d requests", err, len(requests))
		}
	})
	for _, address := range []string{"/hooks/post", "/relay?method=chat.postMessage", "/relay/notchat.postMessage",
		"/api/chat.postMessage/", "/api/CHAT.POSTMESSAGE", "/api/chat.postMessage#x", "/api/chat.postMessage?x=1",
		"/api/chat.postMessage?"} {
		t.Run("an API at "+address+" is not asked", func(t *testing.T) {
			srv, a := destination(t, says(200, `{"ok":false,"error":"invalid_auth"}`))
			err := NewSlack(config.Slack{Token: "t", Channel: "#x", APIURL: srv.URL + address}).Check(context.Background())
			if requests, _ := a.seen(); refusal(err) != "unchecked" || len(requests) != 0 {
				t.Fatalf("err = %v after %q", err, requests)
			}
		})
	}
	for address, asked := range map[string]string{
		"/gw/slack/chat.postMessage":   "/gw/slack/auth.test",
		"/gw%2Fslack/chat.postMessage": "/gw%2Fslack/auth.test",
		"/a//chat.postMessage":         "/a//auth.test",
		"/chat.postMessage":            "/auth.test",
	} {
		t.Run("an API at "+address+" is asked beside it", func(t *testing.T) {
			srv, a := destination(t, says(200, `{"ok":true}`))
			err := NewSlack(config.Slack{Token: "t", Channel: "#x", APIURL: srv.URL + address}).Check(context.Background())
			if requests, _ := a.seen(); err != nil || len(requests) != 1 || !strings.HasPrefix(requests[0], "POST "+asked+" ") {
				t.Fatalf("err = %v after %q", err, requests)
			}
		})
	}
	t.Run("an error that is not one of Slack's codes is not quoted", func(t *testing.T) {
		srv, _ := destination(t, says(200, `{"ok":false,"error":"echo xoxb-SECRET"}`))
		err := bot(srv).Check(context.Background())
		if refusal(err) != "unknown" || strings.Contains(err.Error(), "SECRET") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("Slack itself is asked at its own address", func(t *testing.T) {
		if got := NewSlack(config.Slack{Token: "t", Channel: "#x"}).cfg.APIURL; got != "https://slack.com/api/chat.postMessage" {
			t.Fatalf("the default address is %q, and auth.test is looked for beside it", got)
		}
	})
	t.Run("nobody there", func(t *testing.T) {
		srv, _ := destination(t, says(200, `{"ok":true}`))
		s := bot(srv)
		srv.Close()
		if err := s.Check(context.Background()); refusal(err) != "unknown" || strings.Contains(err.Error(), "SECRET") {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestOpsgenieCheck(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		want   string
	}{
		{"a key the API does not know", 401, "refused"},
		{"a key it knows: the alert has no message", 422, "accepted"},
		{"an answer about the alert", 400, "accepted"},
		{"a key without the right, or a proxy", 403, "unknown"},
		{"a wrong address", 404, "unknown"},
		{"something that takes anything", 202, "unknown"},
		{"a page instead of an answer", 200, "unknown"},
		{"told to slow down", 429, "unknown"},
		{"the API in trouble", 503, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, a := destination(t, says(tc.status, `{"message":"it says something about SECRET"}`))
			err := NewOpsgenie(config.Alerts{APIKey: "SECRET", APIURL: srv.URL + "/v2/alerts"}).Check(context.Background())
			if got := refusal(err); got != tc.want {
				t.Fatalf("err = %v: %s, want %s", err, got, tc.want)
			}
			if err != nil && strings.Contains(err.Error(), "SECRET") {
				t.Fatalf("the error quotes the key or the answer: %v", err)
			}
			// An alert with nothing in it, to where the alerts go.
			requests, bodies := a.seen()
			if len(requests) != 1 || requests[0] != "POST /v2/alerts GenieKey SECRET application/json" || bodies[0] != "{}" {
				t.Fatalf("asked %q with %q", requests, bodies)
			}
		})
	}
	t.Run("jsm says so by its own name", func(t *testing.T) {
		srv, _ := destination(t, says(401, ""))
		err := NewJSM(config.Alerts{APIKey: "k", APIURL: srv.URL}).Check(context.Background())
		if refusal(err) != "refused" || !strings.HasPrefix(err.Error(), "jsm: the API key was refused") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("nobody there", func(t *testing.T) {
		srv, _ := destination(t, says(422, ""))
		s := NewOpsgenie(config.Alerts{APIKey: "k", APIURL: srv.URL})
		srv.Close()
		if err := s.Check(context.Background()); refusal(err) != "unknown" {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestStdoutIsNotAsked(t *testing.T) {
	if _, ok := any(NewStdout(io.Discard)).(Checker); ok {
		t.Fatal("stdout has nothing to ask")
	}
}

// A check gives up when its context does, and then it says that it could
// not tell, not that it was refused.
func TestChecksGiveUpInTime(t *testing.T) {
	hang := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-hang }))
	// Cleanups run last first: the handlers have to be let go before Close
	// waits for them.
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(hang) })
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() { <-hang; conn.Close() }()
		}
	}()
	host, p, _ := net.SplitHostPort(l.Addr().String())
	port, _ := strconv.Atoi(p)

	for name, c := range map[string]Checker{
		"slack":    NewSlack(config.Slack{Token: "t", Channel: "#x", APIURL: srv.URL + "/api/chat.postMessage"}),
		"opsgenie": NewOpsgenie(config.Alerts{APIKey: "k", APIURL: srv.URL}),
		"email":    NewEmail(config.Email{Host: host, Port: port, TLS: config.TLSNone, From: "a@example.com", To: []string{"b@example.com"}}),
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			started := time.Now()
			err := c.Check(ctx)
			if took := time.Since(started); took > 5*time.Second {
				t.Errorf("gave up after %s", took)
			}
			if refusal(err) != "unknown" {
				t.Errorf("err = %v, want one that does not tell", err)
			}
		})
	}
}
