package sink

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"net/smtp"
	"net/textproto"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

const (
	emailDefaultLogLines = 100
	emailTimeout         = 30 * time.Second
)

// Email sends records as plain-text mail through an SMTP server.
type Email struct {
	cfg  config.Email
	from string   // bare address for the envelope
	to   []string // bare addresses for the envelope
	// The From and To headers, rendered once from the parsed addresses.
	fromHeader, toHeader string
	now                  func() time.Time
	log                  *slog.Logger // nil means slog.Default()
}

// NewEmail returns an email sink for a validated configuration.
func NewEmail(cfg config.Email) *Email {
	if cfg.TLS == "" {
		cfg.TLS = config.TLSStartTLS
	}
	if cfg.Port == 0 {
		cfg.Port = 587
		if cfg.TLS == config.TLSImplicit {
			cfg.Port = 465
		}
	}
	if cfg.LogLines <= 0 {
		cfg.LogLines = emailDefaultLogLines
	}
	from := parseAddress(cfg.From)
	e := &Email{cfg: cfg, from: from.Address, fromHeader: from.String(), now: time.Now}
	var to []string
	for _, s := range cfg.To {
		a := parseAddress(s)
		e.to = append(e.to, a.Address)
		to = append(to, a.String())
	}
	// One recipient per line keeps a long list within the 998 bytes a line
	// of a message may have.
	e.toHeader = strings.Join(to, ",\r\n ")
	return e
}

// parseAddress splits a configured address into the display name and the
// bare address: the envelope takes the bare address, and the header is
// written from the parts, which encodes a display name that is not ASCII and
// leaves no way for a line break to get into the header.
func parseAddress(s string) *mail.Address {
	if a, err := mail.ParseAddress(s); err == nil {
		return a
	}
	return &mail.Address{Address: oneLine(s)}
}

// localHost reports whether name is this machine, by the rule of net/smtp:
// the only host a password is sent to without encryption.
func localHost(name string) bool {
	return name == "localhost" || name == "127.0.0.1" || name == "::1"
}

func (e *Email) logger() *slog.Logger {
	if e.log != nil {
		return e.log
	}
	return slog.Default()
}

// Send implements Sink.
func (e *Email) Send(ctx context.Context, rec *model.Record) error {
	msg := e.message(rec)
	return e.converse(ctx, func(c *smtp.Client) error { return e.deliver(c, msg) })
}

// Check implements Checker: it goes as far as a delivery does before it
// names the sender, through the greeting, TLS and the login, and leaves.
// A server that asks for no login is only greeted.
func (e *Email) Check(ctx context.Context) error {
	return e.converse(ctx, func(c *smtp.Client) error {
		_ = c.Quit()
		return nil
	})
}

// converse connects to the server and logs in, as far as the configuration
// asks for that, and leaves the rest of the conversation to then.
func (e *Email) converse(ctx context.Context, then func(c *smtp.Client) error) error {
	ctx, cancel := context.WithTimeout(ctx, emailTimeout)
	defer cancel()
	addr := net.JoinHostPort(e.cfg.Host, strconv.Itoa(e.cfg.Port))
	tlsConfig := &tls.Config{ServerName: e.cfg.Host, MinVersion: tls.VersionTLS12}

	var conn net.Conn
	var err error
	if e.cfg.TLS == config.TLSImplicit {
		conn, err = (&tls.Dialer{Config: tlsConfig}).DialContext(ctx, "tcp", addr)
	} else {
		conn, err = (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return fmt.Errorf("email: connecting to %s: %w", addr, err)
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	// Closing the connection is what interrupts a conversation that is cancelled.
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()

	if err := e.session(conn, tlsConfig, then); err != nil {
		return classifySMTP(err)
	}
	return nil
}

func (e *Email) session(conn net.Conn, tlsConfig *tls.Config, then func(c *smtp.Client) error) error {
	c, err := smtp.NewClient(conn, e.cfg.Host)
	if err != nil {
		return err
	}
	defer c.Close()
	// net/smtp greets the server on the first command that needs it, and
	// Extension drops the error of that: a server that cannot answer just
	// now would look like one that offers neither STARTTLS nor a login,
	// which no retry can change. Greeting first keeps the error.
	if err := c.Hello("localhost"); err != nil {
		return err
	}

	if e.cfg.TLS == config.TLSStartTLS {
		if ok, _ := c.Extension("STARTTLS"); !ok {
			// Carrying on in the clear would hand the password to anybody on the path.
			hint := "set tls: none to send without encryption"
			if e.cfg.Username != "" && !localHost(e.cfg.Host) {
				hint = "a password is not sent without encryption, so use a port that offers TLS, or remove email.username and email.password and set tls: none"
			}
			return &PermanentError{Err: errors.New("the server does not offer STARTTLS; " + hint)}
		}
		if err := c.StartTLS(tlsConfig); err != nil {
			return err
		}
	}
	if e.cfg.Username != "" {
		// net/smtp refuses to send a password in the clear, except to this
		// machine, and its refusal looks like a failure worth retrying.
		if _, encrypted := c.TLSConnectionState(); !encrypted && !localHost(e.cfg.Host) {
			return &PermanentError{Err: errors.New("authentication: a password is not sent over an unencrypted connection; set tls: starttls or tls: tls, or remove email.username and email.password")}
		}
		auth, err := e.auth(c)
		if err != nil {
			return err
		}
		if err := c.Auth(auth); err != nil {
			return fmt.Errorf("authentication: %w", refusedLogin(err))
		}
	}
	return then(c)
}

func (e *Email) deliver(c *smtp.Client, msg []byte) error {
	if err := c.Mail(e.from); err != nil {
		return err
	}
	// A recipient the server refuses must not cost the others their mail: the
	// message goes to those it accepts.
	var refused []string
	var refusal error
	for _, to := range e.to {
		err := c.Rcpt(to)
		var reply *textproto.Error
		switch {
		case err == nil:
		case errors.As(err, &reply) && reply.Code >= 500:
			refused = append(refused, to)
			if refusal == nil {
				refusal = err
			}
		default:
			// A temporary failure fails the attempt for everybody: sending to
			// the others now and again on the retry would give them the mail twice.
			return fmt.Errorf("recipient %s: %w", to, err)
		}
	}
	if refusal != nil && len(refused) == len(e.to) {
		return fmt.Errorf("the server refused every recipient (%s): %w", strings.Join(refused, ", "), refusal)
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	if _, err := w.Write(msg); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	// The message is accepted once DATA is closed; a failing QUIT changes nothing.
	_ = c.Quit()
	if len(refused) > 0 {
		e.logger().Warn("email: the server refused some recipients; the message went to the others",
			"refused", refused, "error", refusal)
	}
	return nil
}

// enhancedStatus is the code at the start of a reply that says more
// exactly what went wrong, e.g. 5.7.8 for credentials that are not taken.
var enhancedStatus = regexp.MustCompile(`^[245]\.\d{1,3}\.\d{1,3}\b`)

// refusedLogin keeps the server's words out of a failed login, all but its
// codes: a server may quote the command it refuses, whole or cut short, and
// the command carries the credentials, in base64. An answer that is not a
// reply at all says nothing that can be acted on.
func refusedLogin(err error) error {
	var reply *textproto.Error
	if !errors.As(err, &reply) {
		var protocol textproto.ProtocolError
		if errors.As(err, &protocol) {
			return errors.New("the server's answer is not an SMTP reply")
		}
		return err
	}
	return &textproto.Error{Code: reply.Code, Msg: enhancedStatus.FindString(reply.Msg)}
}

// auth picks a mechanism the server offers. PLAIN is the standard one; some
// servers, Microsoft 365 among them, only offer LOGIN.
func (e *Email) auth(c *smtp.Client) (smtp.Auth, error) {
	_, mechanisms := c.Extension("AUTH")
	offered := strings.Fields(strings.ToUpper(mechanisms))
	has := func(m string) bool {
		for _, o := range offered {
			if o == m {
				return true
			}
		}
		return false
	}
	switch {
	case has("PLAIN"):
		return smtp.PlainAuth("", e.cfg.Username, e.cfg.Password, e.cfg.Host), nil
	case has("LOGIN"):
		return &loginAuth{username: e.cfg.Username, password: e.cfg.Password, host: e.cfg.Host}, nil
	}
	return nil, &PermanentError{Err: fmt.Errorf("the server offers no supported authentication mechanism (it offers: %s)", orDefault(mechanisms, "none"))}
}

// loginAuth implements the LOGIN mechanism, which net/smtp leaves out.
type loginAuth struct{ username, password, host string }

func (a *loginAuth) Start(server *smtp.ServerInfo) (string, []byte, error) {
	// Same rule as smtp.PlainAuth: never send the password in the clear,
	// except to this machine.
	if !server.TLS && !localHost(server.Name) {
		return "", nil, errors.New("unencrypted connection")
	}
	if server.Name != a.host {
		return "", nil, errors.New("wrong host name")
	}
	return "LOGIN", nil, nil
}

func (a *loginAuth) Next(fromServer []byte, more bool) ([]byte, error) {
	if !more {
		return nil, nil
	}
	switch prompt := strings.ToLower(string(fromServer)); {
	case strings.HasPrefix(prompt, "username"):
		return []byte(a.username), nil
	case strings.HasPrefix(prompt, "password"):
		return []byte(a.password), nil
	}
	// Not quoted: a challenge may say anything, the password included.
	return nil, errors.New("unexpected server challenge")
}

// classifySMTP decides whether sending again can help: a 5xx reply is a
// refusal, anything else (4xx, a broken connection) may pass.
func classifySMTP(err error) error {
	var permanent *PermanentError
	if errors.As(err, &permanent) {
		return &PermanentError{Err: fmt.Errorf("email: %w", permanent.Err)}
	}
	var reply *textproto.Error
	if errors.As(err, &reply) && reply.Code >= 500 {
		return &PermanentError{Err: fmt.Errorf("email: %w", err)}
	}
	return fmt.Errorf("email: %w", err)
}

func (e *Email) message(rec *model.Record) []byte {
	now := e.now()
	domain := "jeblog"
	if _, d, ok := strings.Cut(e.from, "@"); ok && d != "" {
		domain = d
	}
	id := sha256.Sum256([]byte(rec.ID + "|" + strings.Join(e.to, ",")))
	// Records about the same subject refer to one made-up parent message,
	// which makes mail clients show them as a single thread.
	thread := sha256.Sum256([]byte(rec.Cluster + "|" + rec.GroupKey()))

	var b bytes.Buffer
	header := func(name, value string) {
		b.WriteString(name + ": " + value + "\r\n")
	}
	header("From", e.fromHeader)
	header("To", e.toHeader)
	header("Subject", mime.QEncoding.Encode("utf-8", oneLine(summary(rec))))
	header("Date", now.Format(time.RFC1123Z))
	header("Message-ID", fmt.Sprintf("<%s.%d@%s>", hex.EncodeToString(id[:12]), now.UnixNano(), domain))
	header("References", fmt.Sprintf("<%s@%s>", hex.EncodeToString(thread[:12]), domain))
	header("X-Jeblog-Kind", string(rec.Kind))
	header("Auto-Submitted", "auto-generated")
	header("MIME-Version", "1.0")
	header("Content-Type", "text/plain; charset=utf-8")
	header("Content-Transfer-Encoding", "quoted-printable")
	b.WriteString("\r\n")

	qp := quotedprintable.NewWriter(&b)
	_, _ = qp.Write([]byte(strings.ReplaceAll(e.body(rec), "\n", "\r\n")))
	_ = qp.Close()
	return b.Bytes()
}

func (e *Email) body(rec *model.Record) string {
	var b strings.Builder
	field := func(name, value string) {
		if value != "" {
			fmt.Fprintf(&b, "%-11s %s\n", name+":", oneLine(value))
		}
	}

	switch {
	case rec.Crash != nil:
		c := rec.Crash
		fmt.Fprintf(&b, "Container %s of pod %s/%s terminated: %s.\n\n", rec.Container, rec.Namespace, rec.Pod, orDefault(rec.Reason, "unknown reason"))
		exit := strconv.Itoa(int(c.ExitCode))
		if c.Signal != 0 {
			exit += fmt.Sprintf(" (signal %d)", c.Signal)
		}
		field("Cluster", rec.Cluster)
		field("Namespace", rec.Namespace)
		field("Workload", rec.Workload)
		field("Pod", rec.Pod)
		field("Container", rec.Container)
		field("Node", rec.Node)
		field("Exit code", exit)
		field("Restarts", strconv.Itoa(int(c.RestartCount)))
		if !c.StartedAt.IsZero() {
			field("Started", c.StartedAt.UTC().Format(time.RFC3339))
		}
		if !c.FinishedAt.IsZero() {
			field("Finished", c.FinishedAt.UTC().Format(time.RFC3339))
		}
		if rec.Message != "" {
			b.WriteString("\n" + strings.TrimSpace(rec.Message) + "\n")
		}
		switch {
		case c.Logs != "":
			fmt.Fprintf(&b, "\nLast log lines:\n%s\n%s\n", strings.Repeat("-", 60), lastLines(c.Logs, e.cfg.LogLines))
		case c.LogsError != "":
			b.WriteString("\nLogs unavailable: " + c.LogsError + "\n")
		default:
			b.WriteString("\nThe container wrote no logs.\n")
		}
		if h := hint(rec); h != "" {
			b.WriteString("\n" + h + "\n")
		}
	case rec.Event != nil:
		ev := rec.Event
		fmt.Fprintf(&b, "%s event %s on %s.\n\n", orDefault(ev.Type, "Kubernetes"), rec.Reason, ev.Object)
		if rec.Message != "" {
			b.WriteString(strings.TrimSpace(rec.Message) + "\n\n")
		}
		field("Cluster", rec.Cluster)
		field("Namespace", rec.Namespace)
		field("Object", ev.Object)
		field("Workload", rec.Workload)
		field("Container", rec.Container)
		field("Node", rec.Node)
		field("Source", ev.Source)
		field("Count", strconv.Itoa(int(ev.Count)))
		if !ev.FirstSeen.IsZero() {
			field("First seen", ev.FirstSeen.UTC().Format(time.RFC3339))
		}
		if !rec.Time.IsZero() {
			field("Last seen", rec.Time.UTC().Format(time.RFC3339))
		}
		if h := hint(rec); h != "" {
			b.WriteString("\n" + h + "\n")
		}
	case rec.Lifecycle != nil:
		l := rec.Lifecycle
		b.WriteString(strings.TrimSpace(rec.Message) + "\n\n")
		field("Cluster", rec.Cluster)
		field("Namespace", rec.Namespace)
		field("Replica", l.Replica)
		field("Version", l.Version)
		if !l.DownSince.IsZero() {
			field("Down since", l.DownSince.UTC().Format(time.RFC3339))
		}
		if !l.RunningSince.IsZero() {
			field("Up since", l.RunningSince.UTC().Format(time.RFC3339))
		}
		field("Record", l.Record)
	}
	b.WriteString("\n-- \nSent by jeblog\n")
	return b.String()
}

// oneLine keeps a value from breaking out of a header or a field.
func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}
