package config

import (
	"encoding/json"
	"os"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/yaml"
)

func env(vars map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := vars[k]; return v, ok }
}

func TestParseDefaults(t *testing.T) {
	cfg, err := Parse([]byte(""), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Crashes.Enabled || !cfg.Events.Enabled {
		t.Errorf("crashes and events should be enabled by default: %+v", cfg)
	}
	if cfg.Crashes.TailLines != 100 || cfg.MaxAge.D() != 10*time.Minute {
		t.Errorf("unexpected defaults: %+v", cfg)
	}
	if len(cfg.Sinks) != 1 || cfg.Sinks[0].Type != SinkStdout || len(cfg.Routes) != 1 {
		t.Errorf("an empty file should route everything to stdout: %+v", cfg)
	}
}

func TestParseFull(t *testing.T) {
	cfg, err := Parse([]byte(`
cluster: prod
maxAge: 5m
crashes:
  tailLines: 20
events:
  types: [Warning, Normal]
ignore:
  - namespaces: [kube-system]
    kinds: [event]
sinks:
  - name: stdout
    type: stdout
  - name: ops
    type: slack
    slack:
      webhookURL: ${HOOK}
  - name: team
    type: slack
    slack:
      token: ${TOKEN}
      channel: "#team"
routes:
  - sinks: [stdout]
  - name: checkout
    match:
      namespaces: [shop]
      workloads: [Deployment/checkout]
    sinks: [team]
    throttle: 10m
    stop: true
  - match:
      kinds: [event]
    sinks: [ops]
`), env(map[string]string{"HOOK": "https://hooks.example/x", "TOKEN": "xoxb-1"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Sinks[1].Slack.WebhookURL != "https://hooks.example/x" || cfg.Sinks[2].Slack.Token != "xoxb-1" {
		t.Errorf("environment references were not expanded: %+v", cfg.Sinks)
	}
	if !cfg.Crashes.Enabled {
		t.Error("setting crashes.tailLines must not disable crashes")
	}
	if cfg.Crashes.TailLines != 20 || cfg.Crashes.LimitBytes != 64*1024 {
		t.Errorf("crashes: %+v", cfg.Crashes)
	}
	if cfg.Routes[0].Name != "route-0" || cfg.Routes[1].Throttle.D() != 10*time.Minute || !cfg.Routes[1].Stop {
		t.Errorf("routes: %+v", cfg.Routes)
	}
}

func TestParseErrors(t *testing.T) {
	cases := map[string]struct {
		yaml string
		want string
	}{
		"unknown field":               {"clutser: x", "clutser"},
		"missing env":                 {"sinks: [{name: s, type: slack, slack: {webhookURL: '${NOPE}'}}]\nroutes: [{sinks: [s]}]", "NOPE"},
		"unknown sink":                {"sinks: [{name: a, type: stdout}]\nroutes: [{sinks: [b]}]", `unknown sink "b"`},
		"duplicate sink":              {"sinks: [{name: a, type: stdout}, {name: a, type: stdout}]\nroutes: [{sinks: [a]}]", "duplicate"},
		"unknown sink type":           {"sinks: [{name: a, type: pager}]\nroutes: [{sinks: [a]}]", "unknown type"},
		"slack without target":        {"sinks: [{name: a, type: slack, slack: {}}]\nroutes: [{sinks: [a]}]", "webhookURL"},
		"slack token without channel": {"sinks: [{name: a, type: slack, slack: {token: t}}]\nroutes: [{sinks: [a]}]", "channel"},
		"slack both":                  {"sinks: [{name: a, type: slack, slack: {token: t, channel: c, webhookURL: u}}]\nroutes: [{sinks: [a]}]", "only one"},
		"no routes":                   {"sinks: [{name: a, type: stdout}]", "at least one route"},
		"route without sinks":         {"sinks: [{name: a, type: stdout}]\nroutes: [{name: r}]", "at least one sink"},
		"bad kind":                    {"sinks: [{name: a, type: stdout}]\nroutes: [{sinks: [a], match: {kinds: [crush]}}]", "unknown kind"},
		"kind as a glob":              {"sinks: [{name: a, type: stdout}]\nroutes: [{sinks: [a], match: {kinds: ['*']}}]", "unknown kind"},
		"bad match event type":        {"sinks: [{name: a, type: stdout}]\nroutes: [{sinks: [a], match: {eventTypes: [warn]}}]", "unknown type"},
		"bad glob":                    {"sinks: [{name: a, type: stdout}]\nroutes: [{sinks: [a], match: {namespaces: ['[a']}}]", "malformed pattern"},
		"workload without kind":       {"sinks: [{name: a, type: stdout}]\nroutes: [{sinks: [a], match: {workloads: [checkout]}}]", "Kind/name"},
		"empty ignore":                {"ignore: [{}]", "drop every record"},
		"bad duration":                {"maxAge: 10", "duration"},
		"short claim ttl":             {"ha: {claimTTL: 1s}", "claimTTL"},
		"retention below max age":     {"maxAge: 3h", "retention"},
		"bad event type":              {"events: {types: [Error]}", "unknown type"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml), env(nil))
			if err == nil {
				t.Fatal("expected an error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

// Routing compares kinds and event types without regard to case, so loading
// must not be stricter.
func TestMatchKindsAndEventTypesInAnyCase(t *testing.T) {
	cfg, err := Parse([]byte(`
sinks: [{name: a, type: stdout}]
ignore:
  - kinds: [EVENT]
    eventTypes: [normal]
routes:
  - sinks: [a]
    match:
      kinds: [Crash, event]
      eventTypes: [warning, NORMAL, Warning]
`), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if m := cfg.Routes[0].Match; len(m.Kinds) != 2 || len(m.EventTypes) != 3 {
		t.Errorf("match = %+v", m)
	}

	_, err = Parse([]byte("sinks: [{name: a, type: stdout}]\nroutes: [{sinks: [a], match: {kinds: [Lifecycle]}}]"), env(nil))
	if err == nil || !strings.Contains(err.Error(), "lifecycle.sinks") {
		t.Errorf("error = %v, want a pointer to lifecycle.sinks", err)
	}
}

// What a sink is given must at least be something it can send: a URL is a
// URL, and a secret has no newline left over from the file it came from.
// These would otherwise fail on every delivery of a configuration that was
// reported as valid.
func TestSinkAddressesAndSecrets(t *testing.T) {
	slack := func(section string) string {
		return "sinks: [{name: a, type: slack, slack: " + section + "}]\nroutes: [{sinks: [a]}]"
	}
	alerts := func(kind, section string) string {
		return "sinks: [{name: a, type: " + kind + ", " + kind + ": " + section + "}]\nroutes: [{sinks: [a]}]"
	}
	cases := map[string]struct {
		yaml  string
		value string
		want  string
	}{
		"webhook without scheme":      {slack("{webhookURL: '${V}'}"), "hooks.slack.com/services/T000/B000/SECRET", "slack.webhookURL must begin with https://"},
		"webhook with other scheme":   {slack("{webhookURL: '${V}'}"), "ftp://hooks.slack.com/services/T000/B000/SECRET", "slack.webhookURL must begin with https://"},
		"webhook without host":        {slack("{webhookURL: '${V}'}"), "https:///services/T000/B000/SECRET", "slack.webhookURL names no host"},
		"webhook that does not parse": {slack("{webhookURL: '${V}'}"), "https://hooks.slack.com:SECRET/services", "slack.webhookURL is not a URL"},
		"webhook ending in a newline": {slack("{webhookURL: '${V}'}"), "https://hooks.slack.com/services/T000/B000/SECRET\n", "slack.webhookURL begins or ends with white space"},
		"token ending in a newline":   {slack("{token: '${V}', channel: c}"), "xoxb-SECRET\n", "slack.token begins or ends with white space"},
		"token ending in CRLF":        {slack("{token: '${V}', channel: c}"), "xoxb-SECRET\r\n", "slack.token begins or ends with white space"},
		"token of two lines":          {slack("{token: '${V}', channel: c}"), "xoxb-\nSECRET", "slack.token contains a line break"},
		"slack api address":           {slack("{token: t, channel: c, apiURL: '${V}'}"), "not a url", "slack.apiURL must begin with https://"},
		"opsgenie key":                {alerts("opsgenie", "{apiKey: '${V}'}"), "SECRET\n", "opsgenie.apiKey begins or ends with white space"},
		"opsgenie api address":        {alerts("opsgenie", "{apiKey: k, apiURL: '${V}'}"), "not a url", "opsgenie.apiURL must begin with https://"},
		"jsm key":                     {alerts("jsm", "{apiKey: '${V}'}"), " SECRET", "jsm.apiKey begins or ends with white space"},
		"jsm api address":             {alerts("jsm", "{apiKey: k, apiURL: '${V}'}"), "api.atlassian.com/SECRET", "jsm.apiURL must begin with https://"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml), env(map[string]string{"V": tc.value}))
			if err == nil {
				t.Fatal("expected an error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not mention %q", err, tc.want)
			}
			if strings.Contains(err.Error(), "SECRET") {
				t.Errorf("the value leaked into the error: %q", err)
			}
		})
	}

	good := map[string]string{
		"webhook":            slack("{webhookURL: 'https://hooks.slack.com/services/T000/B000/XXXX'}"),
		"webhook over http":  slack("{webhookURL: 'http://127.0.0.1:8080/hook'}"),
		"token and proxy":    slack("{token: xoxb-1, channel: c, apiURL: 'HTTPS://slack.proxy.example/api/chat.postMessage'}"),
		"alerts and proxy":   alerts("jsm", "{apiKey: 0a1b2c3d-0000-4000-8000-000000000000, apiURL: 'https://proxy.example:8443/alerts'}"),
		"key with a space":   alerts("opsgenie", "{apiKey: 'two words'}"),
		"address with query": alerts("opsgenie", "{apiKey: k, apiURL: 'https://[2001:db8::1]/v2/alerts?x=1'}"),
	}
	for name, yaml := range good {
		if _, err := Parse([]byte(yaml), env(nil)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestParseAlertSinks(t *testing.T) {
	cfg, err := Parse([]byte(`
sinks:
  - name: oncall
    type: opsgenie
    opsgenie:
      apiKey: ${KEY}
      region: eu
      priority: P2
      tags: [k8s]
      responders:
        - {type: team, name: platform}
  - name: oncall-jsm
    type: jsm
    jsm:
      apiKey: ${KEY}
routes:
  - sinks: [oncall, oncall-jsm]
`), env(map[string]string{"KEY": "secret"}))
	if err != nil {
		t.Fatal(err)
	}
	if o := cfg.Sinks[0].Opsgenie; o.APIKey != "secret" || o.Region != "eu" || o.Responders[0].Name != "platform" {
		t.Errorf("opsgenie: %+v", o)
	}
	if cfg.Sinks[1].JSM.APIKey != "secret" {
		t.Errorf("jsm: %+v", cfg.Sinks[1].JSM)
	}

	bad := map[string]string{
		"sinks: [{name: a, type: opsgenie}]\nroutes: [{sinks: [a]}]":                                                              "opsgenie section is required",
		"sinks: [{name: a, type: jsm, jsm: {}}]\nroutes: [{sinks: [a]}]":                                                          "jsm.apiKey is required",
		"sinks: [{name: a, type: jsm, jsm: {apiKey: k, region: eu}}]\nroutes: [{sinks: [a]}]":                                     "does not apply",
		"sinks: [{name: a, type: opsgenie, opsgenie: {apiKey: k, region: mars}}]\nroutes: [{sinks: [a]}]":                         "unknown region",
		"sinks: [{name: a, type: opsgenie, opsgenie: {apiKey: k, priority: high}}]\nroutes: [{sinks: [a]}]":                       "unknown priority",
		"sinks: [{name: a, type: opsgenie, opsgenie: {apiKey: k, responders: [{type: group, name: x}]}}]\nroutes: [{sinks: [a]}]": "unknown type",
		"sinks: [{name: a, type: opsgenie, opsgenie: {apiKey: k, responders: [{type: team}]}}]\nroutes: [{sinks: [a]}]":           "set id, name or username",
	}
	for yaml, want := range bad {
		if _, err := Parse([]byte(yaml), env(nil)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s\n\terror %v does not mention %q", yaml, err, want)
		}
	}
}

func TestParseEmailSink(t *testing.T) {
	cfg, err := Parse([]byte(`
sinks:
  - name: mail
    type: email
    email:
      host: smtp.example.com
      username: jeblog
      password: ${SMTP_PASSWORD}
      from: Jeblog <jeblog@example.com>
      to: [ops@example.com]
routes:
  - sinks: [mail]
`), env(map[string]string{"SMTP_PASSWORD": "p4ss"}))
	if err != nil {
		t.Fatal(err)
	}
	if e := cfg.Sinks[0].Email; e.Password != "p4ss" || e.Host != "smtp.example.com" || len(e.To) != 1 {
		t.Errorf("email: %+v", e)
	}

	bad := map[string]string{
		"{}":                                     "email.host is required",
		"{host: h, from: a@b.c}":                 "at least one address",
		"{host: h, to: [d@e.f]}":                 "email.from is required",
		"{host: h, from: nonsense, to: [d@e.f]}": "is not an address",
		"{host: h, from: a@b.c, to: ['not an address']}":   "is not an address",
		"{host: h, from: a@b.c, to: [d@e.f], tls: ssl}":    "unknown mode",
		"{host: h, from: a@b.c, to: [d@e.f], username: u}": "must be set together",
		"{host: h, from: a@b.c, to: [d@e.f], port: 70000}": "is not a port",
		// The port has its own key, and the sink adds it to the host.
		"{host: 'smtp.example.com:587', from: a@b.c, to: [d@e.f]}":    "the port goes in email.port",
		"{host: '[::1]:25', from: a@b.c, to: [d@e.f]}":                "the port goes in email.port",
		"{host: 'smtp://smtp.example.com', from: a@b.c, to: [d@e.f]}": "is not a host name",
		"{host: \"smtp.example.com\\n\", from: a@b.c, to: [d@e.f]}":   "is not a host name",
		// net/smtp never sends a password in the clear, except to this machine.
		"{host: relay.internal, tls: none, username: u, password: p, from: a@b.c, to: [d@e.f]}": "tls: none cannot be combined",
		"{host: 127.0.0.2, tls: none, username: u, password: p, from: a@b.c, to: [d@e.f]}":      "tls: none cannot be combined",
		"{host: h, username: u, password: \"p4ss\\n\", from: a@b.c, to: [d@e.f]}":               "email.password begins or ends with a line break",
	}
	for section, want := range bad {
		yaml := "sinks: [{name: a, type: email, email: " + section + "}]\nroutes: [{sinks: [a]}]"
		_, err := Parse([]byte(yaml), env(nil))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s\n\terror %v does not mention %q", section, err, want)
		}
		if err != nil && strings.Contains(err.Error(), "p4ss") {
			t.Errorf("the password leaked into the error: %v", err)
		}
	}

	good := []string{
		"{host: relay.internal, tls: none, from: a@b.c, to: [d@e.f]}",
		"{host: localhost, tls: none, username: u, password: p, from: a@b.c, to: [d@e.f]}",
		"{host: 127.0.0.1, port: 2525, tls: none, username: u, password: p, from: a@b.c, to: [d@e.f]}",
		"{host: '::1', tls: none, username: u, password: p, from: a@b.c, to: [d@e.f]}",
		"{host: '2001:db8::25', username: u, password: ' spaces are part of it ', from: a@b.c, to: [d@e.f]}",
	}
	for _, section := range good {
		yaml := "sinks: [{name: a, type: email, email: " + section + "}]\nroutes: [{sinks: [a]}]"
		if _, err := Parse([]byte(yaml), env(nil)); err != nil {
			t.Errorf("%s\n\t%v", section, err)
		}
	}
}

func TestSecretsCannotChangeTheStructure(t *testing.T) {
	// Passwords contain anything. None of this may be read as YAML.
	nasty := map[string]string{
		"comment":   "abc #def",
		"mapping":   "key: value",
		"quotes":    `it's "quoted"`,
		"flow":      "{a: [b]}",
		"multiline": "line1\nsinks: []",
		"reference": "${OTHER}",
		"empty":     "",
	}
	for name, secret := range nasty {
		t.Run(name, func(t *testing.T) {
			cfg, err := Parse([]byte(`
cluster: before ${SMTP_PASSWORD} after
sinks:
  - name: mail
    type: email
    email:
      host: smtp.example.com
      username: jeblog
      password: ${SMTP_PASSWORD}
      from: a@b.c
      to: [d@e.f]
routes:
  - sinks: [mail]
`), env(map[string]string{"SMTP_PASSWORD": secret}))
			if secret == "" {
				// An empty password next to a username is a mistake worth reporting.
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.Sinks[0].Email.Password; got != secret {
				t.Errorf("password = %q, want %q", got, secret)
			}
			if got, want := cfg.Cluster, "before "+secret+" after"; got != want {
				t.Errorf("cluster = %q, want %q", got, want)
			}
		})
	}
}

func TestParseRejectsDuplicateKeys(t *testing.T) {
	if _, err := Parse([]byte("cluster: a\ncluster: b\n"), env(nil)); err == nil {
		t.Fatal("expected an error for a duplicate key")
	}
}

func TestParseCommentOnlyFile(t *testing.T) {
	cfg, err := Parse([]byte("# nothing here\n"), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Routes) != 1 {
		t.Errorf("routes: %+v", cfg.Routes)
	}
}

func TestParseLifecycle(t *testing.T) {
	cfg, err := Parse([]byte(`
sinks:
  - {name: out, type: stdout}
  - {name: ops, type: stdout}
routes:
  - sinks: [out]
lifecycle:
  sinks: [ops]
  debug: true
`), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Lifecycle.Sinks) != 1 || cfg.Lifecycle.Sinks[0] != "ops" || !cfg.Lifecycle.Debug {
		t.Errorf("lifecycle = %+v", cfg.Lifecycle)
	}

	// Left out, jeblog reports about itself nowhere but in its log.
	cfg, err = Parse([]byte("sinks: [{name: out, type: stdout}]\nroutes: [{sinks: [out]}]"), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Lifecycle.Sinks) != 0 || cfg.Lifecycle.Debug {
		t.Errorf("lifecycle should be off by default: %+v", cfg.Lifecycle)
	}

	// With nothing configured at all, everything goes to stdout, this too.
	cfg, err = Parse(nil, env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Lifecycle.Sinks) != 1 || cfg.Lifecycle.Sinks[0] != "stdout" {
		t.Errorf("lifecycle of an empty configuration = %+v", cfg.Lifecycle)
	}

	_, err = Parse([]byte("sinks: [{name: out, type: stdout}]\nroutes: [{sinks: [out]}]\nlifecycle: {sinks: [nope]}"), env(nil))
	if err == nil || !strings.Contains(err.Error(), `lifecycle.sinks: unknown sink "nope"`) {
		t.Errorf("error = %v, want the unknown lifecycle sink", err)
	}
	// Lifecycle records are not routed, so a route cannot ask for them.
	_, err = Parse([]byte("sinks: [{name: out, type: stdout}]\nroutes: [{sinks: [out], match: {kinds: [lifecycle]}}]"), env(nil))
	if err == nil || !strings.Contains(err.Error(), "lifecycle.sinks") {
		t.Errorf("error = %v, want a pointer to lifecycle.sinks", err)
	}
}

// The digest tells configurations apart, and nothing else.
func TestDigest(t *testing.T) {
	digest := func(file string, vars map[string]string) string {
		t.Helper()
		cfg, err := Parse([]byte(file), env(vars))
		if err != nil {
			t.Fatal(err)
		}
		return cfg.Digest()
	}
	const file = "cluster: a\nsinks:\n  - name: chat\n    type: slack\n    slack: {token: \"${TOKEN}\", channel: \"#ops\"}\nroutes: [{sinks: [chat]}]\n"
	one := digest(file, map[string]string{"TOKEN": "xoxb-one"})
	if len(one) != 12 {
		t.Fatalf("digest = %q, want 12 characters", one)
	}
	if got := digest("# a comment\n\n"+file, map[string]string{"TOKEN": "xoxb-one"}); got != one {
		t.Error("a comment changed the digest")
	}
	if got := digest(file, map[string]string{"TOKEN": "xoxb-two"}); got != one {
		t.Error("the value of a secret changed the digest")
	}
	if got := digest(strings.Replace(file, "cluster: a", "cluster: b", 1), map[string]string{"TOKEN": "xoxb-one"}); got == one {
		t.Error("another configuration has the same digest")
	}
	if got := (&Config{}).Digest(); got != "" {
		t.Errorf("a configuration that was not parsed has the digest %q", got)
	}
}

func TestParsePodYoungerThan(t *testing.T) {
	cfg, err := Parse([]byte("sinks: [{name: out, type: stdout}]\nroutes: [{sinks: [out]}]\nignore: [{reasons: [Unhealthy], podYoungerThan: 5m}]"), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Ignore[0].PodYoungerThan.D(); got != 5*time.Minute {
		t.Errorf("podYoungerThan = %v, want 5m", got)
	}
	// On its own it is a condition: the entry is not one that matches everything.
	if (Match{PodYoungerThan: Duration(time.Minute)}).IsZero() {
		t.Error("a match with only podYoungerThan counts as empty")
	}
	_, err = Parse([]byte("sinks: [{name: out, type: stdout}]\nroutes: [{sinks: [out]}]\nignore: [{podYoungerThan: -5m}]"), env(nil))
	if err == nil || !strings.Contains(err.Error(), "podYoungerThan") {
		t.Errorf("error = %v, want the negative duration refused", err)
	}

	// A part of a message that is empty would match all of them.
	_, err = Parse([]byte("sinks: [{name: out, type: stdout}]\nroutes: [{sinks: [out]}]\nignore: [{messageContains: [\"pull QPS exceeded\", \" \"]}]"), env(nil))
	if err == nil || !strings.Contains(err.Error(), "messageContains") {
		t.Errorf("error = %v, want the empty part refused", err)
	}
	cfg, err = Parse([]byte("sinks: [{name: out, type: stdout}]\nroutes: [{sinks: [out]}]\nignore: [{messageContains: [\"pull QPS exceeded\"]}]"), env(nil))
	if err != nil || len(cfg.Ignore[0].MessageContains) != 1 || cfg.Ignore[0].IsZero() {
		t.Errorf("messageContains: %+v, %v", cfg, err)
	}

	// The same for the age of an event.
	cfg, err = Parse([]byte("sinks: [{name: out, type: stdout}]\nroutes: [{sinks: [out]}]\nignore: [{eventYoungerThan: 5m}]"), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if m := cfg.Ignore[0]; m.EventYoungerThan.D() != 5*time.Minute || m.IsZero() {
		t.Errorf("ignore[0] = %+v, want eventYoungerThan of 5m", m)
	}
	_, err = Parse([]byte("sinks: [{name: out, type: stdout}]\nroutes: [{sinks: [out]}]\nignore: [{eventYoungerThan: -5m}]"), env(nil))
	if err == nil || !strings.Contains(err.Error(), "eventYoungerThan") {
		t.Errorf("error = %v, want the negative duration refused", err)
	}
}

func TestParseEventFewerThan(t *testing.T) {
	parse := func(condition string) (*Config, error) {
		return Parse([]byte("sinks: [{name: out, type: stdout}]\nroutes: [{sinks: [out]}]\nignore: [{eventFewerThan: "+condition+"}]"), env(nil))
	}
	cfg, err := parse("{count: 8, within: 5m}")
	if err != nil {
		t.Fatal(err)
	}
	if m := cfg.Ignore[0]; m.EventFewerThan != (Frequency{Count: 8, Within: Duration(5 * time.Minute)}) || m.IsZero() {
		t.Errorf("ignore[0] = %+v, want fewer than 8 within 5m", m)
	}
	if _, err := parse("{count: 1000, within: 1h}"); err != nil {
		t.Errorf("the most that can be asked for is refused: %v", err)
	}
	for condition, want := range map[string]string{
		"{within: 5m}":              "eventFewerThan.count",
		"{count: 8}":                "eventFewerThan.within",
		"{count: 1, within: 5m}":    "eventFewerThan.count",
		"{count: -8, within: 5m}":   "eventFewerThan.count",
		"{count: 1001, within: 5m}": "eventFewerThan.count",
		"{count: 8, within: -5m}":   "eventFewerThan.within",
		"{count: 8, within: 61m}":   "eventFewerThan.within",
		"{count: 8, in: 5m}":        "in",
		"8":                         "eventFewerThan",
	} {
		if _, err := parse(condition); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("eventFewerThan: %s: got %v, want an error about %s", condition, err, want)
		}
	}
}

// The README says that config.example.yaml shows every option. This holds
// the file to it: it loads, and it has every key the structs have.
func TestExampleShowsEveryOption(t *testing.T) {
	data, err := os.ReadFile("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Parse(data, func(name string) (string, bool) { return "https://example.test/" + name, true }); err != nil {
		t.Fatalf("the example is not a valid configuration: %v", err)
	}

	// The overrides of an address are shown commented out, because a line
	// that is set is in effect for whoever copies the file.
	text := regexp.MustCompile(`(?m)^(\s+)# (apiURL:)`).ReplaceAllString(string(data), "$1$2")
	raw, err := yaml.YAMLToJSONStrict([]byte(text))
	if err != nil {
		t.Fatal(err)
	}
	var tree any
	if err := json.Unmarshal(raw, &tree); err != nil {
		t.Fatal(err)
	}
	shown := map[string]bool{}
	options(reflect.TypeFor[Config](), tree, shown)
	if len(shown) < 40 {
		t.Fatalf("found only %d options in the structs", len(shown))
	}
	for name, ok := range shown {
		if !ok {
			t.Errorf("config.example.yaml does not show %s", name)
		}
	}
}

// options lists the keys of t and of everything below it as "Type.key", and
// marks those that node, the same place in a parsed file, has.
func options(t reflect.Type, node any, shown map[string]bool) {
	// A type that decodes itself is a value, not a group of options.
	if reflect.PointerTo(t).Implements(reflect.TypeFor[json.Unmarshaler]()) {
		return
	}
	switch t.Kind() {
	case reflect.Pointer:
		options(t.Elem(), node, shown)
	case reflect.Slice:
		items, _ := node.([]any)
		// One more, so that the keys of an element are listed for an empty list too.
		for _, item := range append(items, nil) {
			options(t.Elem(), item, shown)
		}
	case reflect.Struct:
		object, _ := node.(map[string]any)
		for i := range t.NumField() {
			f := t.Field(i)
			if !f.IsExported() {
				continue
			}
			key, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			value, ok := object[key]
			name := t.Name() + "." + key
			shown[name] = shown[name] || ok
			options(f.Type, value, shown)
		}
	}
}
