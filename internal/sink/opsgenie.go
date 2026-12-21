package sink

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"golang.org/x/time/rate"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

const (
	opsgenieURL   = "https://api.opsgenie.com/v2/alerts"
	opsgenieEUURL = "https://api.eu.opsgenie.com/v2/alerts"
	// Jira Service Management Operations took Opsgenie over, together with its
	// alert API: the same payload and the same GenieKey authorization, with
	// the key of an API integration.
	jsmURL = "https://api.atlassian.com/jsm/ops/integration/v2/alerts"

	// Limits of the alert API, in characters.
	alertMessageLimit     = 130
	alertDescriptionLimit = 15000
	alertEntityLimit      = 512
	alertTagLimit         = 50
	alertMaxTags          = 20

	alertDefaultLogLines = 50
	alertDefaultPriority = "P3"
	// The lowest priority there is: informational.
	alertLifecyclePriority = "P5"
)

// Opsgenie opens alerts through the Opsgenie alert API, which Jira Service
// Management Operations serves as well.
type Opsgenie struct {
	cfg     config.Alerts
	what    string
	client  *http.Client
	limiter *rate.Limiter
}

// NewOpsgenie returns a sink for Opsgenie.
func NewOpsgenie(cfg config.Alerts) *Opsgenie {
	url := opsgenieURL
	if cfg.Region == "eu" {
		url = opsgenieEUURL
	}
	return newAlerts(cfg, url, "opsgenie")
}

// NewJSM returns a sink for Jira Service Management Operations.
func NewJSM(cfg config.Alerts) *Opsgenie {
	return newAlerts(cfg, jsmURL, "jsm")
}

func newAlerts(cfg config.Alerts, url, what string) *Opsgenie {
	if cfg.APIURL == "" {
		cfg.APIURL = url
	}
	if cfg.Priority == "" {
		cfg.Priority = alertDefaultPriority
	}
	if cfg.LogLines <= 0 {
		cfg.LogLines = alertDefaultLogLines
	}
	return &Opsgenie{
		cfg:     cfg,
		what:    what,
		client:  &http.Client{Timeout: 15 * time.Second},
		limiter: rate.NewLimiter(rate.Limit(5), 10),
	}
}

type alert struct {
	Message     string             `json:"message"`
	Alias       string             `json:"alias"`
	Description string             `json:"description,omitempty"`
	Responders  []config.Responder `json:"responders,omitempty"`
	Tags        []string           `json:"tags,omitempty"`
	Details     map[string]string  `json:"details,omitempty"`
	Entity      string             `json:"entity,omitempty"`
	Source      string             `json:"source"`
	Priority    string             `json:"priority"`
}

// Send implements Sink.
func (o *Opsgenie) Send(ctx context.Context, rec *model.Record) error {
	body, err := json.Marshal(o.alert(rec))
	if err != nil {
		return &PermanentError{Err: err}
	}
	if err := o.limiter.Wait(ctx); err != nil {
		return err
	}
	req, err := post(ctx, o.what, o.cfg.APIURL, "GenieKey "+o.cfg.APIKey, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	_, err = do(o.client, req, o.what)
	return err
}

// Check implements Checker. The alert API has no call that only asks about a
// key, so an alert with nothing in it is sent, to the address the alerts go
// to: the API answers 401 when it does not know the key, and when it does,
// it refuses the alert for having no message, with 422, or 400 for some
// fault it finds first. No alert is opened either way. Only the 401 counts
// as a refusal. Any other answer does not show that the key was taken; it
// may come from something on the way or from a wrong address, and it gets a
// warning, without the body, which is not known to say nothing of the key.
func (o *Opsgenie) Check(ctx context.Context) error {
	req, err := post(ctx, o.what, o.cfg.APIURL, "GenieKey "+o.cfg.APIKey, []byte("{}"))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	status, _, _, err := exchange(o.client, req, o.what)
	switch {
	case err != nil:
		return err
	case status == http.StatusUnauthorized:
		return &PermanentError{Err: fmt.Errorf("%s: the API key was refused: status %d", o.what, status)}
	case status == http.StatusUnprocessableEntity, status == http.StatusBadRequest:
		return nil
	}
	return fmt.Errorf("%s: an alert with nothing in it was answered with status %d, which does not tell whether the key was taken", o.what, status)
}

func (o *Opsgenie) alert(rec *model.Record) alert {
	where := subject(rec)

	details := map[string]string{"kind": string(rec.Kind)}
	set := func(k, v string) {
		if v != "" {
			details[k] = v
		}
	}
	set("cluster", rec.Cluster)
	set("namespace", rec.Namespace)
	set("workload", rec.Workload)
	set("pod", rec.Pod)
	set("container", rec.Container)
	set("node", rec.Node)
	set("reason", rec.Reason)

	var desc strings.Builder
	switch {
	case rec.Crash != nil:
		c := rec.Crash
		details["exitCode"] = fmt.Sprint(c.ExitCode)
		details["restartCount"] = fmt.Sprint(c.RestartCount)
		fmt.Fprintf(&desc, "Container %s of pod %s/%s terminated with exit code %d", rec.Container, rec.Namespace, rec.Pod, c.ExitCode)
		if c.Signal != 0 {
			fmt.Fprintf(&desc, " (signal %d)", c.Signal)
		}
		fmt.Fprintf(&desc, ", reason %s. Restarts: %d.\n", orDefault(rec.Reason, "unknown"), c.RestartCount)
		if rec.Message != "" {
			desc.WriteString("\n" + plainHead(rec.Message, 2000) + "\n")
		}
		if h := hint(rec); h != "" {
			desc.WriteString("\n" + h + "\n")
		}
		switch {
		case c.Logs != "":
			header := "\nLast log lines:\n"
			logs := plainTail(lastLines(c.Logs, o.cfg.LogLines), alertDescriptionLimit-desc.Len()-len(header))
			desc.WriteString(header + logs)
		case c.LogsError != "":
			desc.WriteString("\nLogs unavailable: " + plainHead(c.LogsError, 500))
		default:
			desc.WriteString("\nThe container wrote no logs.")
		}
	case rec.Event != nil:
		e := rec.Event
		set("eventType", e.Type)
		set("object", e.Object)
		set("source", e.Source)
		details["count"] = fmt.Sprint(e.Count)
		fmt.Fprintf(&desc, "%s event %s on %s in namespace %s, seen %d time(s).\n\n%s",
			e.Type, rec.Reason, e.Object, rec.Namespace, e.Count, plainHead(rec.Message, 10000))
		if h := hint(rec); h != "" {
			desc.WriteString("\n\n" + h)
		}
	case rec.Lifecycle != nil:
		l := rec.Lifecycle
		set("replica", l.Replica)
		set("version", l.Version)
		set("record", l.Record)
		desc.WriteString(plainHead(rec.Message, 10000))
	}
	priority := o.cfg.Priority
	if rec.Kind == model.KindLifecycle {
		// What jeblog says about itself is for the record, not a reason to
		// page anybody, whatever the priority of the crashes is.
		priority = alertLifecyclePriority
	}

	tags := []string{"jeblog", string(rec.Kind)}
	for _, t := range o.cfg.Tags {
		if len(tags) < alertMaxTags {
			tags = append(tags, plainHead(t, alertTagLimit))
		}
	}

	// Alerts that share an alias are one alert: while it is open, every
	// further occurrence only raises its count. So a container that keeps
	// crashing pages once, not on every restart.
	sum := sha256.Sum256([]byte(rec.Cluster + "|" + rec.GroupKey()))

	return alert{
		Message:     plainHead(summary(rec), alertMessageLimit),
		Alias:       "jeblog-" + hex.EncodeToString(sum[:16]),
		Description: plainHead(desc.String(), alertDescriptionLimit),
		Responders:  o.cfg.Responders,
		Tags:        tags,
		Details:     details,
		Entity:      plainHead(where, alertEntityLimit),
		Source:      "jeblog",
		Priority:    priority,
	}
}
