package sink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/time/rate"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

const (
	slackPostMessageURL = "https://slack.com/api/chat.postMessage"
	// Slack rejects a section whose text is longer than 3000 characters.
	slackSectionLimit   = 3000
	slackDefaultLogLine = 30

	colorCrash   = "#d32f2f"
	colorWarning = "#f9a825"
	colorNormal  = "#607d8b"
	colorStarted = "#2e7d32"
)

// Slack posts records to a Slack channel, through chat.postMessage with a bot
// token or through an incoming webhook.
type Slack struct {
	cfg     config.Slack
	client  *http.Client
	limiter *rate.Limiter
}

// NewSlack returns a Slack sink.
func NewSlack(cfg config.Slack) *Slack {
	if cfg.LogLines <= 0 {
		cfg.LogLines = slackDefaultLogLine
	}
	if cfg.APIURL == "" {
		cfg.APIURL = slackPostMessageURL
	}
	return &Slack{
		cfg:    cfg,
		client: &http.Client{Timeout: 15 * time.Second},
		// Slack allows roughly one message per second per channel, with short bursts.
		limiter: rate.NewLimiter(rate.Every(time.Second), 3),
	}
}

// slackMessage is a headline with the details attached. Slack shows the text
// only where it cannot show blocks, in a notification for one, as long as
// the message has blocks of its own; with nothing but an attachment the text
// would be the body of the message, and everything would be said twice. The
// details are an attachment because only an attachment has a colour.
type slackMessage struct {
	Channel     string            `json:"channel,omitempty"`
	Text        string            `json:"text"`
	Blocks      []slackBlock      `json:"blocks"`
	Attachments []slackAttachment `json:"attachments,omitempty"`
}

type slackAttachment struct {
	Color  string       `json:"color"`
	Blocks []slackBlock `json:"blocks"`
}

type slackBlock struct {
	Type   string      `json:"type"`
	Text   *slackText  `json:"text,omitempty"`
	Fields []slackText `json:"fields,omitempty"`
}

type slackText struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

func mrkdwn(s string) *slackText { return &slackText{Type: "mrkdwn", Text: s} }

// Send implements Sink.
func (s *Slack) Send(ctx context.Context, rec *model.Record) error {
	msg := s.message(rec)
	body, err := json.Marshal(msg)
	if err != nil {
		return &PermanentError{Err: err}
	}
	if err := s.limiter.Wait(ctx); err != nil {
		return err
	}

	target, authorization := s.cfg.WebhookURL, ""
	if s.cfg.Token != "" {
		target, authorization = s.cfg.APIURL, "Bearer "+s.cfg.Token
	}
	req, err := post(ctx, "slack", target, authorization, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")

	data, err := do(s.client, req, "slack")
	if err != nil || s.cfg.Token == "" {
		return err
	}

	// chat.postMessage reports failures in the body of a 200 response.
	var result struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return fmt.Errorf("slack: unreadable response: %w", err)
	}
	switch {
	case result.OK:
		return nil
	case result.Error == "ratelimited":
		return &RetryAfterError{After: 5 * time.Second, Err: errors.New("slack: rate limited")}
	case result.Error == "internal_error", result.Error == "fatal_error", result.Error == "service_unavailable":
		return fmt.Errorf("slack: %s", result.Error)
	default:
		return &PermanentError{Err: fmt.Errorf("slack: %s", result.Error)}
	}
}

// slackRefusals are the answers of auth.test that are about the token and
// nothing else: it is not one, or it is one no longer.
var slackRefusals = []string{"invalid_auth", "not_authed", "account_inactive", "token_revoked", "token_expired"}

// slackCode is what an error of the Web API looks like.
var slackCode = regexp.MustCompile(`^[a-z_]{1,64}$`)

// Check implements Checker for a bot token, by auth.test, which asks for no
// scope and posts nothing. It is asked beside chat.postMessage, so an apiURL
// of its own is asked too, as long as its path ends in chat.postMessage and
// it has neither a query nor a fragment; any other is not asked, and neither is an incoming
// webhook, which cannot be asked without posting to it. Whether the bot may
// post to the channel is not asked: that takes a scope the bot does not need
// for posting.
func (s *Slack) Check(ctx context.Context) error {
	if s.cfg.Token == "" {
		return ErrUnchecked
	}
	// Beside it, character for character, as the address is written.
	u, err := url.Parse(s.cfg.APIURL)
	if err != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || !strings.HasSuffix(u.EscapedPath(), "/chat.postMessage") {
		return ErrUnchecked
	}
	req, err := post(ctx, "slack", strings.TrimSuffix(s.cfg.APIURL, "chat.postMessage")+"auth.test", "Bearer "+s.cfg.Token, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	status, _, data, err := exchange(s.client, req, "slack")
	if err != nil {
		return err
	}
	// Slack answers a call it has understood with 200, whatever it says;
	// anything else may come from something on the way.
	var result struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
	}
	if status != http.StatusOK || json.Unmarshal(data, &result) != nil {
		return fmt.Errorf("slack: auth.test: an answer that is not Slack's, with status %d", status)
	}
	switch {
	case result.OK:
		return nil
	case slices.Contains(slackRefusals, result.Error):
		return &PermanentError{Err: fmt.Errorf("slack: the token was refused: %s", result.Error)}
	case slackCode.MatchString(result.Error):
		return fmt.Errorf("slack: auth.test: %s", result.Error)
	}
	// Not quoted: it is not one of Slack's codes, and nobody knows what it says.
	return errors.New("slack: auth.test: an answer that is neither a yes nor one of Slack's errors")
}

// message renders a record. The summary is escaped like the blocks: an
// event message is free text from the cluster and could otherwise mention
// <!channel> or disguise a link.
func (s *Slack) message(rec *model.Record) slackMessage {
	msg := slackMessage{Channel: s.cfg.Channel}
	var att slackAttachment
	var summary string
	switch rec.Kind {
	case model.KindCrash:
		summary, att = s.crash(rec)
	case model.KindLifecycle:
		summary, att = s.lifecycle(rec)
	default:
		summary, att = s.event(rec)
	}
	// The first block is the headline; the rest are the details.
	msg.Text = summary
	msg.Blocks, att.Blocks = att.Blocks[:1], att.Blocks[1:]
	if len(att.Blocks) > 0 {
		msg.Attachments = []slackAttachment{att}
	}
	return msg
}

func (s *Slack) crash(rec *model.Record) (string, slackAttachment) {
	c := rec.Crash
	if c == nil {
		c = &model.Crash{}
	}
	title := fmt.Sprintf(":boom: *%s* in `%s/%s`, container `%s`",
		escape(orDefault(rec.Reason, "Crash")), escape(rec.Namespace), escape(rec.Pod), escape(rec.Container))

	exit := fmt.Sprintf("%d", c.ExitCode)
	if c.Signal != 0 {
		exit += fmt.Sprintf(" (signal %d)", c.Signal)
	}
	fields := []slackText{}
	add := func(name, value string) {
		if value != "" {
			fields = append(fields, *mrkdwn("*" + name + "*\n" + escape(value)))
		}
	}
	add("Cluster", rec.Cluster)
	add("Workload", rec.Workload)
	add("Exit code", exit)
	add("Restarts", strconv.Itoa(int(c.RestartCount)))
	add("Node", rec.Node)
	if !c.FinishedAt.IsZero() {
		add("Finished", c.FinishedAt.UTC().Format(time.RFC3339))
	}

	blocks := []slackBlock{
		{Type: "section", Text: mrkdwn(title)},
		{Type: "section", Fields: fields},
	}
	if rec.Message != "" {
		blocks = append(blocks, slackBlock{Type: "section", Text: mrkdwn(code(rec.Message, 1000))})
	}
	blocks = append(blocks, hintBlocks(rec)...)
	switch {
	case c.Logs != "":
		blocks = append(blocks, slackBlock{Type: "section", Text: mrkdwn(codeBlock(c.Logs, s.cfg.LogLines))})
	case c.LogsError != "":
		blocks = append(blocks, slackBlock{Type: "section", Text: mrkdwn("_Logs unavailable: " + escapeHead(c.LogsError, 500) + "_")})
	default:
		blocks = append(blocks, slackBlock{Type: "section", Text: mrkdwn("_The container wrote no logs._")})
	}

	fallback := fmt.Sprintf("%s in %s/%s, container %s (exit code %d)",
		escape(orDefault(rec.Reason, "Crash")), escape(rec.Namespace), escape(rec.Pod), escape(rec.Container), c.ExitCode)
	return fallback, slackAttachment{Color: colorCrash, Blocks: blocks}
}

func (s *Slack) event(rec *model.Record) (string, slackAttachment) {
	e := rec.Event
	if e == nil {
		e = &model.Event{}
	}
	icon, color := ":warning:", colorWarning
	if e.Type == "Normal" {
		icon, color = ":information_source:", colorNormal
	}
	title := fmt.Sprintf("%s *%s* on `%s` in `%s`", icon, escape(rec.Reason), escape(e.Object), escape(rec.Namespace))
	if e.Count > 1 {
		title += fmt.Sprintf(" (×%d)", e.Count)
	}

	fields := []slackText{}
	add := func(name, value string) {
		if value != "" {
			fields = append(fields, *mrkdwn("*" + name + "*\n" + escape(value)))
		}
	}
	add("Cluster", rec.Cluster)
	add("Workload", rec.Workload)
	add("Source", e.Source)
	add("Node", rec.Node)

	blocks := []slackBlock{{Type: "section", Text: mrkdwn(title)}}
	if rec.Message != "" {
		blocks = append(blocks, slackBlock{Type: "section", Text: mrkdwn(code(rec.Message, 2500))})
	}
	if len(fields) > 0 {
		blocks = append(blocks, slackBlock{Type: "section", Fields: fields})
	}
	blocks = append(blocks, hintBlocks(rec)...)

	fallback := fmt.Sprintf("%s on %s in %s: %s", escape(rec.Reason), escape(e.Object), escape(rec.Namespace), escapeHead(rec.Message, 200))
	return fallback, slackAttachment{Color: color, Blocks: blocks}
}

// hintBlocks is the hint of a record, when it has one: what jeblog knows
// about records like it, and the entry that drops them.
func hintBlocks(rec *model.Record) []slackBlock {
	if rec.Hint == nil {
		return nil
	}
	text := fmt.Sprintf(":bulb: %s\nTo drop records like this one, add `- hints: [%s]` to `ignore`.",
		escape(rec.Hint.Text), escape(rec.Hint.Name))
	return []slackBlock{{Type: "section", Text: mrkdwn(text)}}
}

func (s *Slack) lifecycle(rec *model.Record) (string, slackAttachment) {
	l := rec.Lifecycle
	if l == nil {
		l = &model.Lifecycle{}
	}
	icon, color := ":gear:", colorNormal
	switch rec.Reason {
	case model.ReasonServiceStarted:
		icon, color = ":rocket:", colorStarted
	case model.ReasonServiceUpdated:
		icon, color = ":arrows_counterclockwise:", colorStarted
	}

	fields := []slackText{}
	add := func(name, value string) {
		if value != "" {
			fields = append(fields, *mrkdwn("*" + name + "*\n" + escape(value)))
		}
	}
	add("Cluster", rec.Cluster)
	add("Namespace", rec.Namespace)
	add("Replica", l.Replica)
	add("Version", l.Version)
	add("Version before", l.PreviousVersion)

	blocks := []slackBlock{{Type: "section", Text: mrkdwn(icon + " *" + escape(lifecycleTitle(rec)) + "*")}}
	if rec.Message != "" {
		blocks = append(blocks, slackBlock{Type: "section", Text: mrkdwn(escapeHead(rec.Message, 2500))})
	}
	if len(fields) > 0 {
		blocks = append(blocks, slackBlock{Type: "section", Fields: fields})
	}
	return escape(summary(rec)) + ": " + escapeHead(rec.Message, 200), slackAttachment{Color: color, Blocks: blocks}
}

// escape makes a string safe to embed in Slack mrkdwn.
func escape(s string) string {
	return slackEscaper.Replace(s)
}

var slackEscaper = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

func escapedLen(r rune) int {
	switch r {
	case '&':
		return len("&amp;")
	case '<', '>':
		return len("&lt;")
	}
	return utf8.RuneLen(r)
}

func escapedLenOf(s string) int {
	n := 0
	for _, r := range strings.ToValidUTF8(s, "\uFFFD") {
		n += escapedLen(r)
	}
	return n
}

// escapeHead escapes s, keeping as much of its beginning as fits in n bytes.
// Cutting before escaping keeps entities and multi-byte characters whole.
func escapeHead(s string, n int) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	used := 0
	for i, r := range s {
		used += escapedLen(r)
		if used > n {
			return escape(s[:i]) + "…"
		}
	}
	return escape(s)
}

// escapeTail escapes s, keeping as much of its end as fits in n bytes.
func escapeTail(s string, n int) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	used, start := 0, len(s)
	for start > 0 {
		r, size := utf8.DecodeLastRuneInString(s[:start])
		if used+escapedLen(r) > n {
			break
		}
		used += escapedLen(r)
		start -= size
	}
	return escape(s[start:])
}

// codeBlock formats the last lines of logs as a code block that fits a
// section. When the logs do not fit, the end is kept: the last lines before a
// crash are the interesting ones.
// code renders what a program said, such as the message of an event, word
// for word in a fixed-width block. A text that does not fit loses its end.
func code(s string, limit int) string {
	const fence = "```"
	s = strings.ReplaceAll(strings.TrimRight(s, "\n"), fence, "'''")
	return fence + "\n" + escapeHead(s, limit) + "\n" + fence
}

func codeBlock(logs string, maxLines int) string {
	const fence = "```"
	// A run of backticks inside the logs would close the block early.
	lines := strings.Split(strings.ReplaceAll(lastLines(logs, maxLines), fence, "'''"), "\n")

	budget := slackSectionLimit - 2*len(fence) - 2 // two newlines inside the fences
	first := len(lines)
	for first > 0 {
		need := escapedLenOf(lines[first-1]) + 1
		if need > budget {
			break
		}
		budget -= need
		first--
	}
	var text string
	if first == len(lines) {
		// Not even the last line fits; show its end.
		text = escapeTail(lines[len(lines)-1], budget)
	} else {
		text = escape(strings.ToValidUTF8(strings.Join(lines[first:], "\n"), "\uFFFD"))
	}
	return fence + "\n" + text + "\n" + fence
}
