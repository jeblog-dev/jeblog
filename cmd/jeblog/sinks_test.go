package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
	"github.com/jeblog-dev/jeblog/internal/sink"
)

// answering is a sink whose destination answers a check as it is told to.
type answering struct {
	answer func(ctx context.Context) error
	mu     sync.Mutex
	asked  int
}

func (a *answering) Send(context.Context, *model.Record) error { return nil }

func (a *answering) Check(ctx context.Context) error {
	a.mu.Lock()
	a.asked++
	a.mu.Unlock()
	return a.answer(ctx)
}

func (a *answering) times() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.asked
}

func answers(err error) *answering {
	return &answering{answer: func(context.Context) error { return err }}
}

// silent is a sink that cannot be asked anything.
type silent struct{}

func (silent) Send(context.Context, *model.Record) error { return nil }

// fourSinks routes to chat and, for the reports about jeblog itself, to
// mail, each after out, which cannot be asked; nothing goes to spare.
func fourSinks(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(`
routes:
  - name: quiet
    sinks: [out]
  - name: all
    sinks: [out, chat]
lifecycle:
  sinks: [out, mail]
sinks:
  - name: chat
    type: stdout
  - name: mail
    type: stdout
  - name: spare
    type: stdout
  - name: out
    type: stdout
`), func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestSinksAreAskedAtTheStart(t *testing.T) {
	refusedToken := &sink.PermanentError{Err: errors.New("slack: the token was refused: invalid_auth")}
	down := errors.New("slack: connection refused")

	for _, tc := range []struct {
		name              string
		chat, mail, spare error
		fails             []string // what the error says, when the start is to fail
		warns             []string // what the warnings say: sink=<name> once for each sink warned about
		accepted          string   // what the log says was accepted
	}{
		{name: "all is well", accepted: "sinks=\"[chat mail]\""},
		{name: "a route's sink is refused", chat: refusedToken,
			fails: []string{`sink "chat"`, "invalid_auth"}},
		{name: "the sink of the reports is refused", mail: refusedToken,
			fails: []string{`sink "mail"`, "invalid_auth"}},
		{name: "both are refused, and both are named", chat: refusedToken, mail: refusedToken,
			fails: []string{`sink "chat"`, `sink "mail"`}},
		{name: "a sink nothing goes to is not asked", spare: refusedToken, accepted: "sinks=\"[chat mail]\""},
		{name: "a sink that cannot be reached is a warning", chat: down,
			warns: []string{"sink=chat", "connection refused"}, accepted: "sinks=[mail]"},
		{name: "none can be reached", chat: down, mail: down, warns: []string{"sink=chat", "sink=mail"}},
		{name: "one is refused and one cannot be reached", chat: down, mail: refusedToken,
			fails: []string{`sink "mail"`}, warns: []string{"sink=chat"}},
		{name: "a sink that has no way of asking says nothing", chat: sink.ErrUnchecked, accepted: "sinks=[mail]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logged := &syncBuffer{}
			log := slog.New(slog.NewTextHandler(logged, nil))
			chat, mail, spare := answers(tc.chat), answers(tc.mail), answers(tc.spare)
			sinks := map[string]sink.Sink{"chat": chat, "mail": mail, "spare": spare, "out": silent{}}

			err := checkSinks(context.Background(), log, fourSinks(t), sinks, time.Minute)
			if (err != nil) != (len(tc.fails) > 0) {
				t.Fatalf("err = %v", err)
			}
			for _, want := range tc.fails {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error does not say %q: %v", want, err)
				}
			}
			if strings.Contains(logged.String(), "sink=spare") || (err != nil && strings.Contains(err.Error(), "spare")) {
				t.Errorf("the sink nothing goes to is spoken of: %v\n%s", err, logged.String())
			}
			if chat.times() != 1 || mail.times() != 1 || spare.times() != 0 {
				t.Errorf("asked chat %d, mail %d and spare %d times, want 1, 1 and 0", chat.times(), mail.times(), spare.times())
			}
			sinksWarned := 0
			for _, w := range tc.warns {
				if strings.HasPrefix(w, "sink=") {
					sinksWarned++
				}
			}
			if got := strings.Count(logged.String(), "level=WARN"); got != sinksWarned {
				t.Errorf("%d warnings, want %d:\n%s", got, len(tc.warns), logged.String())
			}
			for _, want := range tc.warns {
				if !strings.Contains(logged.String(), want) {
					t.Errorf("no warning about %s:\n%s", want, logged.String())
				}
			}
			if said := strings.Contains(logged.String(), "take what they were given"); said != (tc.accepted != "") {
				t.Errorf("accepted sinks logged: %v\n%s", said, logged.String())
			}
			if tc.accepted != "" && !strings.Contains(logged.String(), tc.accepted) {
				t.Errorf("the log does not say %s:\n%s", tc.accepted, logged.String())
			}
		})
	}
}

// The sinks are asked at once, and none is waited for longer than the start
// can spare.
func TestSinkThatDoesNotAnswerIsNotWaitedFor(t *testing.T) {
	hangs := func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	logged := &syncBuffer{}
	log := slog.New(slog.NewTextHandler(logged, nil))
	chat, mail := &answering{answer: hangs}, &answering{answer: hangs}
	sinks := map[string]sink.Sink{"chat": chat, "mail": mail, "spare": answers(nil), "out": silent{}}

	started := time.Now()
	if err := checkSinks(context.Background(), log, fourSinks(t), sinks, 300*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(started); took < 300*time.Millisecond || took > 5*time.Second {
		t.Errorf("waited %s for two sinks that take 300ms each to give up on", took)
	}
	if got := strings.Count(logged.String(), "level=WARN"); got != 2 {
		t.Errorf("%d warnings, want one for each sink:\n%s", got, logged.String())
	}

	// One that hangs does not hide the refusal of another: they are asked
	// side by side, and the refusal came before the time was up.
	logged = &syncBuffer{}
	log = slog.New(slog.NewTextHandler(logged, nil))
	refusing := &answering{answer: func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
			return &sink.PermanentError{Err: errors.New("email: authentication: 535 no")}
		}
	}}
	sinks["mail"] = refusing
	if err := checkSinks(context.Background(), log, fourSinks(t), sinks, 300*time.Millisecond); err == nil || !strings.Contains(err.Error(), `sink "mail"`) {
		t.Errorf("err = %v, want the refusal of mail", err)
	}

	// A refusal is an answer, also when the time ran out before the sink
	// had done with the conversation.
	logged = &syncBuffer{}
	log = slog.New(slog.NewTextHandler(logged, nil))
	sinks["mail"] = &answering{answer: func(ctx context.Context) error {
		<-ctx.Done()
		return &sink.PermanentError{Err: errors.New("email: authentication: 535 5.7.8")}
	}}
	if err := checkSinks(context.Background(), log, fourSinks(t), sinks, 300*time.Millisecond); err == nil || !strings.Contains(err.Error(), "535") {
		t.Errorf("err = %v, want the refusal of mail", err)
	}
	sinks["mail"] = mail

	// A replica that is stopped while it asks has nothing to warn about.
	logged = &syncBuffer{}
	log = slog.New(slog.NewTextHandler(logged, nil))
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	if err := checkSinks(ctx, log, fourSinks(t), sinks, time.Minute); err != nil {
		t.Fatal(err)
	}
	if logged.String() != "" {
		t.Errorf("a replica that was stopped logged:\n%s", logged.String())
	}
}

// botConfig delivers everything through a bot whose Slack is at address.
func botConfig(t *testing.T, address string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(`
cluster: test
listen: 127.0.0.1:0
ha:
  claimTTL: 5s
routes:
  - name: all
    sinks: [team]
sinks:
  - name: team
    type: slack
    slack:
      token: xoxb-SECRET
      channel: "#team"
      apiURL: `+address+`/api/chat.postMessage
`), func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// A token that Slack refuses stops the replica before it has joined the
// others or taken anything; one that cannot be asked about does not.
func TestReplicaDoesNotStartWithATokenThatIsRefused(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	answer := `{"ok":false,"error":"invalid_auth"}`
	slack := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		io.WriteString(w, answer)
	}))
	defer slack.Close()

	client := newCluster()
	logged := &syncBuffer{}
	log := slog.New(slog.NewTextHandler(logged, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	err := serve(ctx, log, botConfig(t, slack.URL), client, "jeblog", "jeblog", "replica-a", io.Discard)
	if err == nil || !strings.Contains(err.Error(), `sink "team"`) || !strings.Contains(err.Error(), "invalid_auth") {
		t.Fatalf("err = %v, want one that names the sink and what Slack said", err)
	}
	if strings.Contains(err.Error(), "SECRET") || strings.Contains(logged.String(), "SECRET") {
		t.Fatalf("the token is quoted: %v\n%s", err, logged.String())
	}
	mu.Lock()
	if len(paths) != 1 || paths[0] != "/api/auth.test" {
		t.Errorf("Slack was asked %q, want auth.test and nothing more", paths)
	}
	mu.Unlock()
	// Before anything else, the cluster too.
	if actions := client.Actions(); len(actions) != 0 {
		t.Errorf("the replica asked the cluster %d things first, the first %s %s", len(actions),
			actions[0].GetVerb(), actions[0].GetResource().Resource)
	}
}

func TestReplicaStartsWhenSlackCannotBeAsked(t *testing.T) {
	slack := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	address := slack.URL
	slack.Close()

	client := newCluster()
	logged := &syncBuffer{}
	log := slog.New(slog.NewTextHandler(logged, nil))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, log, botConfig(t, address), client, "jeblog", "jeblog", "replica-a", io.Discard)
	}()

	awaitLog(t, logged, "could not ask")
	awaitLog(t, logged, "the events that were there are dealt with")
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logged.String(), "SECRET") {
		t.Fatalf("the token is quoted:\n%s", logged.String())
	}
}
