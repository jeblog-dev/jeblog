// Package config loads and validates the jeblog configuration file.
package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/mail"
	"net/netip"
	"net/url"
	"os"
	"path"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"

	"sigs.k8s.io/yaml"
)

// Duration is a time.Duration that is written as a string ("30s", "10m") in YAML.
type Duration time.Duration

// UnmarshalJSON implements json.Unmarshaler.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"30s\" or \"10m\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// MarshalJSON implements json.Marshaler.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// D returns the value as a time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// Config is the root of the configuration file.
type Config struct {
	// Cluster is a free-form name added to every record, so that messages from
	// several clusters can share a channel.
	Cluster string `json:"cluster"`
	// Timezone is the IANA name of the time zone that the hours of a match
	// are written in, e.g. Europe/Warsaw. Empty means UTC.
	Timezone string `json:"timezone"`
	// MaxAge is how far back jeblog looks. Crashes and events older than this
	// are ignored, which bounds the catch-up done after a restart; a record
	// that a replica had claimed and not delivered is taken up all the
	// same. Events that a replica has dealt with are not caught up on by
	// the next one.
	MaxAge  Duration `json:"maxAge"`
	Crashes Crashes  `json:"crashes"`
	Events  Events   `json:"events"`
	// Ignore drops every record that matches any of the entries, before routing.
	Ignore []Match `json:"ignore"`
	// Hints configures what jeblog says about the noise it knows.
	Hints  Hinting `json:"hints"`
	Sinks  []Sink  `json:"sinks"`
	Routes []Route `json:"routes"`
	HA     HA      `json:"ha"`
	// Lifecycle configures what jeblog reports about itself.
	Lifecycle Lifecycle `json:"lifecycle"`
	// Listen is the address of the HTTP server with /metrics, /healthz and /readyz.
	Listen string `json:"listen"`

	digest string
}

// Digest identifies the configuration as it is written in the file, before
// the references to the environment are replaced: two replicas with the same
// digest were given the same file. It is empty for a configuration that was
// not parsed from one.
func (c *Config) Digest() string { return c.digest }

// Crashes configures collection of logs from terminated containers.
type Crashes struct {
	Enabled bool `json:"enabled"`
	// TailLines is the number of last log lines collected from a crashed container.
	TailLines int64 `json:"tailLines"`
	// LimitBytes caps the collected logs; the end of the logs is kept.
	LimitBytes int64 `json:"limitBytes"`
	// IncludeCleanExits also reports containers that terminated with exit code 0.
	IncludeCleanExits bool `json:"includeCleanExits"`
	// IncludeDisruptions also reports containers that Kubernetes stopped on
	// purpose: in a pod that was evicted or preempted or whose node shut
	// down, and sidecars stopped because their pod had finished. Those are
	// part of running a cluster, not crashes.
	IncludeDisruptions bool `json:"includeDisruptions"`
}

// Events configures collection of Kubernetes events.
type Events struct {
	Enabled bool `json:"enabled"`
	// Types lists the event types to collect: Warning, Normal.
	Types []string `json:"types"`
}

// HA configures how replicas coordinate.
type HA struct {
	// ClaimTTL is how long a replica may hold a record without renewing its
	// claim before another replica takes the record over.
	ClaimTTL Duration `json:"claimTTL"`
	// Retention is how long a delivered record is remembered.
	Retention Duration `json:"retention"`
}

// Lifecycle configures the reports jeblog makes about itself. They do not go
// through the routes: a start of jeblog is not something that happened in the
// cluster, and it should not page whoever is paged for crashes.
type Lifecycle struct {
	// Sinks receive a message when jeblog starts after no replica had been
	// running: a new installation, or a recovery from an outage of jeblog. A
	// replica that restarts while another one keeps running is not a start.
	// With no sinks the start is only written to the log.
	Sinks []string `json:"sinks"`
	// Debug also reports every replica that starts or is stopped, and every
	// record taken over from a replica that died while delivering it. It
	// shows the replicas covering for each other, and is noisy.
	Debug bool `json:"debug"`
}

// Sink is a destination for records.
type Sink struct {
	Name  string `json:"name"`
	Type  string `json:"type"` // stdout, slack, email, opsgenie or jsm
	Slack *Slack `json:"slack,omitempty"`
	Email *Email `json:"email,omitempty"`
	// Opsgenie configures a sink of type opsgenie.
	Opsgenie *Alerts `json:"opsgenie,omitempty"`
	// JSM configures a sink of type jsm: Jira Service Management Operations,
	// the successor of Opsgenie, which speaks the same alert API.
	JSM *Alerts `json:"jsm,omitempty"`
}

// Email configures a sink that sends mail through an SMTP server.
type Email struct {
	Host string `json:"host"`
	// Port defaults to 465 with tls: tls, to 587 otherwise.
	Port int `json:"port"`
	// TLS is starttls (the default), tls (TLS from the first byte, usually
	// port 465) or none.
	TLS string `json:"tls"`
	// Username and Password are optional; without them no authentication is
	// attempted. A password is never sent without encryption, so they cannot
	// be combined with tls: none, unless the host is this machine.
	Username string   `json:"username"`
	Password string   `json:"password"`
	From     string   `json:"from"`
	To       []string `json:"to"`
	// LogLines caps the number of log lines put in a message.
	LogLines int `json:"logLines"`
}

// Email TLS modes.
const (
	TLSStartTLS = "starttls"
	TLSImplicit = "tls"
	TLSNone     = "none"
)

// Alerts configures a sink that opens alerts in Opsgenie or in Jira Service
// Management Operations.
type Alerts struct {
	// APIKey is the key of an API integration.
	APIKey string `json:"apiKey"`
	// Region selects the Opsgenie instance: us (the default) or eu. It does
	// not apply to jsm.
	Region string `json:"region"`
	// APIURL overrides the address of the alert API.
	APIURL string `json:"apiURL"`
	// Priority of the alerts, P1 to P5. The default is P3.
	Priority string   `json:"priority"`
	Tags     []string `json:"tags"`
	// Responders are notified about the alerts. Without any, the routing
	// rules of the integration decide.
	Responders []Responder `json:"responders"`
	// LogLines caps the number of log lines put in the description of an alert.
	LogLines int `json:"logLines"`
}

// Responder is a team, user, escalation or schedule that an alert is routed
// to. Set the type and one of id, name and username.
type Responder struct {
	Type     string `json:"type"`
	ID       string `json:"id,omitempty"`
	Name     string `json:"name,omitempty"`
	Username string `json:"username,omitempty"`
}

// Slack configures a Slack sink. Set Token and Channel, or else WebhookURL.
type Slack struct {
	WebhookURL string `json:"webhookURL"`
	Token      string `json:"token"`
	Channel    string `json:"channel"`
	// APIURL overrides the chat.postMessage endpoint used with Token.
	APIURL string `json:"apiURL"`
	// LogLines caps the number of log lines put in a message.
	LogLines int `json:"logLines"`
}

// Route sends matching records to sinks.
type Route struct {
	Name  string   `json:"name"`
	Match Match    `json:"match"`
	Sinks []string `json:"sinks"`
	// Throttle delivers at most one record per subject (workload, container
	// and reason) through this route in the given window.
	Throttle Duration `json:"throttle"`
	// Stop ends routing when this route matches; later routes are not evaluated.
	Stop bool `json:"stop"`
}

// Match selects records. All the fields that are set must match; a field
// matches when any of its entries does. Where entries are globs, * matches
// any run of characters except "/". Nothing but labels is case-sensitive.
type Match struct {
	Kinds             []string          `json:"kinds"`             // crash, event
	Namespaces        []string          `json:"namespaces"`        // globs
	ExcludeNamespaces []string          `json:"excludeNamespaces"` // globs
	Workloads         []string          `json:"workloads"`         // globs on "Kind/name"
	Pods              []string          `json:"pods"`              // globs
	Containers        []string          `json:"containers"`        // globs
	Reasons           []string          `json:"reasons"`           // globs, e.g. OOMKilled, BackOff
	MessageContains   []string          `json:"messageContains"`   // parts of the message, in any case
	MessageMatches    []Pattern         `json:"messageMatches"`    // regular expressions on the message
	EventTypes        []string          `json:"eventTypes"`        // Warning, Normal
	Labels            map[string]string `json:"labels"`            // pod labels, exact
	Annotations       map[string]string `json:"annotations"`       // pod annotations, exact
	// PodYoungerThan matches records about a pod that got to its node less
	// than this long before the record's time.
	PodYoungerThan Duration `json:"podYoungerThan"`
	// EventYoungerThan matches an event that first occurred less than this
	// long before the occurrence at hand: one that has not been going on for
	// long.
	EventYoungerThan Duration `json:"eventYoungerThan"`
	// EventFewerThan matches an event that has occurred fewer than a number
	// of times lately: one that is not coming thick and fast.
	EventFewerThan Frequency `json:"eventFewerThan"`
	// Hours matches records from these parts of the week; ExcludeHours
	// matches records from any other time. Both go by the time of the record
	// in the configured time zone.
	Hours        []Hours `json:"hours"`
	ExcludeHours []Hours `json:"excludeHours"`
	// Hints matches records that one of these hints is for: the noise jeblog
	// knows by name. Globs on the names of KnownHints.
	Hints []string `json:"hints"`
}

// Frequency is a number of occurrences in a stretch of time.
type Frequency struct {
	Count  int      `json:"count"`
	Within Duration `json:"within"`
}

// The most that a Frequency can ask for. Occurrences of events are
// remembered this far back and up to this many.
const (
	MaxFrequencyWithin = time.Hour
	MaxFrequencyCount  = 1000
)

// Location returns the time zone that the hours of a match are written in.
func (c *Config) Location() *time.Location {
	if loc, err := time.LoadLocation(c.Timezone); err == nil {
		return loc
	}
	return time.UTC
}

// IsZero reports whether the match has no conditions, and so matches everything.
func (m Match) IsZero() bool {
	return len(m.Kinds)+len(m.Namespaces)+len(m.ExcludeNamespaces)+len(m.Workloads)+
		len(m.Pods)+len(m.Containers)+len(m.Reasons)+len(m.EventTypes)+len(m.Labels) == 0 &&
		m.PodYoungerThan == 0 && m.EventYoungerThan == 0 && m.EventFewerThan == (Frequency{}) &&
		len(m.Hours)+len(m.ExcludeHours)+len(m.Annotations)+len(m.MessageContains)+len(m.MessageMatches)+len(m.Hints) == 0
}

// Sink types.
const (
	SinkStdout   = "stdout"
	SinkSlack    = "slack"
	SinkEmail    = "email"
	SinkOpsgenie = "opsgenie"
	SinkJSM      = "jsm"
)

// Default returns the configuration used for everything the file leaves out.
func Default() Config {
	return Config{
		MaxAge: Duration(10 * time.Minute),
		Crashes: Crashes{
			Enabled:    true,
			TailLines:  100,
			LimitBytes: 64 * 1024,
		},
		Events: Events{
			Enabled: true,
			Types:   []string{"Warning"},
		},
		Hints: Hinting{Enabled: true},
		HA: HA{
			ClaimTTL:  Duration(30 * time.Second),
			Retention: Duration(2 * time.Hour),
		},
		Listen: ":8080",
	}
}

// Load reads, expands and validates the configuration file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(data, os.LookupEnv)
}

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// Parse parses the configuration. References of the form ${NAME} in string
// values are replaced using lookup, which keeps secrets such as Slack webhooks
// out of the file. The replacement happens after the YAML is parsed, so a
// secret may contain any character without changing the structure of the file.
func Parse(data []byte, lookup func(string) (string, bool)) (*Config, error) {
	// Strict: duplicate keys are an error, and so are unknown fields below.
	raw, err := yaml.YAMLToJSONStrict(data)
	if err != nil {
		return nil, fmt.Errorf("parsing configuration: %w", err)
	}
	var tree any
	if err := json.Unmarshal(raw, &tree); err != nil {
		return nil, fmt.Errorf("parsing configuration: %w", err)
	}
	missing := map[string]bool{}
	tree = expand(tree, lookup, missing)
	if len(missing) > 0 {
		names := make([]string, 0, len(missing))
		for name := range missing {
			names = append(names, name)
		}
		sort.Strings(names)
		return nil, fmt.Errorf("environment variables referenced in the configuration are not set: %s",
			strings.Join(names, ", "))
	}

	cfg := Default()
	if tree != nil {
		expanded, err := json.Marshal(tree)
		if err != nil {
			return nil, fmt.Errorf("parsing configuration: %w", err)
		}
		dec := json.NewDecoder(bytes.NewReader(expanded))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&cfg); err != nil {
			return nil, fmt.Errorf("parsing configuration: %w", err)
		}
	}
	if len(cfg.Sinks) == 0 && len(cfg.Routes) == 0 {
		// With nothing configured, behave usefully: write everything to stdout.
		cfg.Sinks = []Sink{{Name: "stdout", Type: SinkStdout}}
		cfg.Routes = []Route{{Name: "default", Sinks: []string{"stdout"}}}
		if len(cfg.Lifecycle.Sinks) == 0 {
			cfg.Lifecycle.Sinks = []string{"stdout"}
		}
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	// Of the parsed file, so that comments and layout do not count, and of
	// the file before the references are replaced, so that it says nothing
	// about a secret.
	sum := sha256.Sum256(raw)
	cfg.digest = hex.EncodeToString(sum[:6])
	return &cfg, nil
}

// expand replaces ${NAME} references in every string value of the tree.
func expand(node any, lookup func(string) (string, bool), missing map[string]bool) any {
	switch v := node.(type) {
	case string:
		return envRef.ReplaceAllStringFunc(v, func(ref string) string {
			name := envRef.FindStringSubmatch(ref)[1]
			value, ok := lookup(name)
			if !ok {
				missing[name] = true
			}
			return value
		})
	case map[string]any:
		for k, child := range v {
			v[k] = expand(child, lookup, missing)
		}
	case []any:
		for i, child := range v {
			v[i] = expand(child, lookup, missing)
		}
	}
	return node
}

// Validate checks the configuration for mistakes.
func (c *Config) Validate() error {
	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if _, err := time.LoadLocation(c.Timezone); err != nil {
		fail("timezone: unknown time zone %q, want a name such as Europe/Warsaw or UTC", c.Timezone)
	}
	if c.MaxAge.D() <= 0 {
		fail("maxAge must be positive")
	}
	if c.Crashes.TailLines <= 0 {
		fail("crashes.tailLines must be positive")
	}
	if c.Crashes.LimitBytes <= 0 {
		fail("crashes.limitBytes must be positive")
	}
	for _, t := range c.Events.Types {
		if t != "Warning" && t != "Normal" {
			fail("events.types: unknown type %q, want Warning or Normal", t)
		}
	}
	if c.Events.Enabled && len(c.Events.Types) == 0 {
		fail("events.types must not be empty when events are enabled")
	}
	if c.HA.ClaimTTL.D() < 5*time.Second {
		fail("ha.claimTTL must be at least 5s")
	}
	if c.HA.Retention.D() < c.MaxAge.D() {
		fail("ha.retention must not be shorter than maxAge, or records would be delivered twice")
	}

	sinks := map[string]bool{}
	for i, s := range c.Sinks {
		where := fmt.Sprintf("sinks[%d]", i)
		if s.Name == "" {
			fail("%s: name is required", where)
		} else {
			where = fmt.Sprintf("sink %q", s.Name)
		}
		if sinks[s.Name] {
			fail("%s: duplicate name", where)
		}
		sinks[s.Name] = true
		switch s.Type {
		case SinkStdout:
		case SinkSlack:
			if err := s.Slack.validate(); err != nil {
				fail("%s: %w", where, err)
			}
		case SinkEmail:
			if err := s.Email.validate(); err != nil {
				fail("%s: %w", where, err)
			}
		case SinkOpsgenie:
			if err := s.Opsgenie.validate(SinkOpsgenie); err != nil {
				fail("%s: %w", where, err)
			}
		case SinkJSM:
			if err := s.JSM.validate(SinkJSM); err != nil {
				fail("%s: %w", where, err)
			}
		case "":
			fail("%s: type is required", where)
		default:
			fail("%s: unknown type %q, want stdout, slack, email, opsgenie or jsm", where, s.Type)
		}
	}

	names := map[string]bool{}
	for i := range c.Routes {
		r := &c.Routes[i]
		if r.Name == "" {
			r.Name = fmt.Sprintf("route-%d", i)
		}
		where := fmt.Sprintf("route %q", r.Name)
		if names[r.Name] {
			fail("%s: duplicate name", where)
		}
		names[r.Name] = true
		if len(r.Sinks) == 0 {
			fail("%s: at least one sink is required", where)
		}
		for _, s := range r.Sinks {
			if !sinks[s] {
				fail("%s: unknown sink %q", where, s)
			}
		}
		if r.Throttle.D() < 0 {
			fail("%s: throttle must not be negative", where)
		}
		if err := r.Match.validate(); err != nil {
			fail("%s: %w", where, err)
		}
	}
	for _, s := range c.Lifecycle.Sinks {
		if !sinks[s] {
			fail("lifecycle.sinks: unknown sink %q", s)
		}
	}
	for i, m := range c.Ignore {
		if m.IsZero() {
			fail("ignore[%d]: an empty match would drop every record", i)
		}
		if err := m.validate(); err != nil {
			fail("ignore[%d]: %w", i, err)
		}
	}
	if len(c.Routes) == 0 {
		fail("at least one route is required")
	}
	return errors.Join(errs...)
}

// checkSecret reports a token or a key that cannot be sent as it is. The
// usual cause is the newline at the end of a Secret made from a file. The
// value is not quoted in the error.
func checkSecret(field, value string) error {
	if value != strings.TrimSpace(value) {
		return fmt.Errorf("%s begins or ends with white space; a value read from a file often ends with a newline", field)
	}
	if strings.ContainsFunc(value, unicode.IsControl) {
		return fmt.Errorf("%s contains a line break or another control character", field)
	}
	return nil
}

// checkURL reports an address that no request can be sent to. The value is
// not quoted in the error either: the address of a Slack webhook is a secret.
func checkURL(field, value string) error {
	if err := checkSecret(field, value); err != nil {
		return err
	}
	u, err := url.Parse(value)
	switch {
	case err != nil:
		return fmt.Errorf("%s is not a URL", field)
	case u.Scheme != "https" && u.Scheme != "http":
		return fmt.Errorf("%s must begin with https:// or http://", field)
	case u.Hostname() == "":
		return fmt.Errorf("%s names no host", field)
	}
	return nil
}

func (s *Slack) validate() error {
	if s == nil {
		return errors.New("the slack section is required")
	}
	var errs []error
	switch {
	case s.WebhookURL == "" && s.Token == "":
		errs = append(errs, errors.New("set slack.token and slack.channel, or slack.webhookURL"))
	case s.WebhookURL != "" && s.Token != "":
		errs = append(errs, errors.New("set only one of slack.webhookURL and slack.token"))
	case s.Token != "" && s.Channel == "":
		errs = append(errs, errors.New("slack.channel is required with slack.token"))
	}
	if s.WebhookURL != "" {
		errs = append(errs, checkURL("slack.webhookURL", s.WebhookURL))
	}
	if s.Token != "" {
		errs = append(errs, checkSecret("slack.token", s.Token))
	}
	if s.APIURL != "" {
		errs = append(errs, checkURL("slack.apiURL", s.APIURL))
	}
	return errors.Join(errs...)
}

// plainHost reports whether host is a name or an IP address and nothing
// else. The sink adds the port, and the brackets of an IPv6 address, itself.
func plainHost(host string) bool {
	if _, err := netip.ParseAddr(host); err == nil {
		return true
	}
	return !strings.ContainsAny(host, ":/[]@") &&
		!strings.ContainsFunc(host, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}

func (e *Email) validate() error {
	if e == nil {
		return errors.New("the email section is required")
	}
	var errs []error
	if e.Host == "" {
		errs = append(errs, errors.New("email.host is required"))
	} else if !plainHost(e.Host) {
		errs = append(errs, fmt.Errorf("email.host: %q is not a host name or an IP address; the port goes in email.port", e.Host))
	}
	if e.Port < 0 || e.Port > 65535 {
		errs = append(errs, fmt.Errorf("email.port: %d is not a port", e.Port))
	}
	switch e.TLS {
	case "", TLSStartTLS, TLSImplicit, TLSNone:
	default:
		errs = append(errs, fmt.Errorf("email.tls: unknown mode %q, want starttls, tls or none", e.TLS))
	}
	if (e.Username == "") != (e.Password == "") {
		errs = append(errs, errors.New("email.username and email.password must be set together"))
	}
	if e.Password != strings.Trim(e.Password, "\r\n") {
		errs = append(errs, errors.New("email.password begins or ends with a line break; a value read from a file often ends with a newline"))
	}
	// The same rule as net/smtp, which refuses at the first delivery.
	if e.TLS == TLSNone && e.Username != "" && e.Host != "localhost" && e.Host != "127.0.0.1" && e.Host != "::1" {
		errs = append(errs, errors.New("email.tls: none cannot be combined with email.username and email.password: a password is not sent "+
			"without encryption, except to localhost; use starttls or tls, or remove the two"))
	}
	if e.From == "" {
		errs = append(errs, errors.New("email.from is required"))
	} else if _, err := mail.ParseAddress(e.From); err != nil {
		errs = append(errs, fmt.Errorf("email.from: %q is not an address", e.From))
	}
	if len(e.To) == 0 {
		errs = append(errs, errors.New("email.to needs at least one address"))
	}
	for _, to := range e.To {
		if _, err := mail.ParseAddress(to); err != nil {
			errs = append(errs, fmt.Errorf("email.to: %q is not an address", to))
		}
	}
	return errors.Join(errs...)
}

func (a *Alerts) validate(section string) error {
	if a == nil {
		return fmt.Errorf("the %s section is required", section)
	}
	var errs []error
	if a.APIKey == "" {
		errs = append(errs, fmt.Errorf("%s.apiKey is required", section))
	} else if err := checkSecret(section+".apiKey", a.APIKey); err != nil {
		errs = append(errs, err)
	}
	if a.APIURL != "" {
		errs = append(errs, checkURL(section+".apiURL", a.APIURL))
	}
	switch a.Region {
	case "", "us", "eu":
		if a.Region != "" && section == SinkJSM {
			errs = append(errs, errors.New("jsm.region does not apply; Jira Service Management has a single address"))
		}
	default:
		errs = append(errs, fmt.Errorf("%s.region: unknown region %q, want us or eu", section, a.Region))
	}
	switch a.Priority {
	case "", "P1", "P2", "P3", "P4", "P5":
	default:
		errs = append(errs, fmt.Errorf("%s.priority: unknown priority %q, want P1 to P5", section, a.Priority))
	}
	for i, r := range a.Responders {
		switch r.Type {
		case "team", "user", "escalation", "schedule":
		default:
			errs = append(errs, fmt.Errorf("%s.responders[%d]: unknown type %q, want team, user, escalation or schedule", section, i, r.Type))
		}
		if r.ID == "" && r.Name == "" && r.Username == "" {
			errs = append(errs, fmt.Errorf("%s.responders[%d]: set id, name or username", section, i))
		}
	}
	return errors.Join(errs...)
}

func (m Match) validate() error {
	var errs []error
	// Kinds and event types are fixed values, not globs. Routing compares
	// them without regard to case, so any case is accepted here.
	for _, k := range m.Kinds {
		switch strings.ToLower(k) {
		case "crash", "event":
		case "lifecycle":
			errs = append(errs, errors.New("match.kinds: lifecycle records are not routed; name their sinks in lifecycle.sinks"))
		default:
			errs = append(errs, fmt.Errorf("match.kinds: unknown kind %q, want crash or event", k))
		}
	}
	for _, t := range m.EventTypes {
		if !strings.EqualFold(t, "Warning") && !strings.EqualFold(t, "Normal") {
			errs = append(errs, fmt.Errorf("match.eventTypes: unknown type %q, want Warning or Normal", t))
		}
	}
	globs := map[string][]string{
		"namespaces":        m.Namespaces,
		"excludeNamespaces": m.ExcludeNamespaces,
		"workloads":         m.Workloads,
		"pods":              m.Pods,
		"containers":        m.Containers,
		"reasons":           m.Reasons,
	}
	for field, patterns := range globs {
		for _, p := range patterns {
			if _, err := path.Match(p, ""); err != nil {
				errs = append(errs, fmt.Errorf("match.%s: malformed pattern %q", field, p))
			}
		}
	}
	for _, part := range m.MessageContains {
		if strings.TrimSpace(part) == "" {
			errs = append(errs, errors.New("match.messageContains: an empty entry would match every message"))
		}
	}
	if m.PodYoungerThan < 0 {
		errs = append(errs, errors.New("match.podYoungerThan: must not be negative"))
	}
	if m.EventYoungerThan < 0 {
		errs = append(errs, errors.New("match.eventYoungerThan: must not be negative"))
	}
	if f := m.EventFewerThan; f != (Frequency{}) {
		// The occurrence at hand counts, so there is never fewer than one.
		if f.Count < 2 || f.Count > MaxFrequencyCount {
			errs = append(errs, fmt.Errorf("match.eventFewerThan.count: must be from 2 to %d", MaxFrequencyCount))
		}
		if f.Within <= 0 || f.Within.D() > MaxFrequencyWithin {
			errs = append(errs, fmt.Errorf("match.eventFewerThan.within: must be more than 0 and at most %s", MaxFrequencyWithin))
		}
	}
	for _, p := range m.Hints {
		if _, err := path.Match(p, ""); err != nil {
			errs = append(errs, fmt.Errorf("match.hints: malformed pattern %q", p))
			continue
		}
		// A name that no hint has would match nothing, without a word.
		known := false
		var names []string
		for _, h := range hints {
			known = known || HintNamed([]string{p}, h.Name)
			names = append(names, h.Name)
		}
		if !known {
			errs = append(errs, fmt.Errorf("match.hints: no hint is called %q; there are %s", p, strings.Join(names, ", ")))
		}
	}
	for _, w := range m.Workloads {
		if !strings.Contains(w, "/") {
			errs = append(errs, fmt.Errorf("match.workloads: %q must have the form Kind/name, e.g. Deployment/checkout or */checkout", w))
		}
	}
	return errors.Join(errs...)
}
