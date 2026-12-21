package sink

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"net/smtp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeblog-dev/jeblog/internal/config"
)

// smtpServer is a tiny SMTP server that accepts mail and remembers it.
type smtpServer struct {
	auth      string // mechanisms to offer, e.g. "PLAIN LOGIN"; empty offers none
	rejectTo  string // recipient to refuse with 550
	deferTo   string // recipient to put off with 451
	failData  int    // reply code for DATA, when not zero
	hello     string // reply to EHLO and HELO, when not empty
	authReply string // reply to AUTH, when not empty
	// loginChallenge is said, in base64, after the password of AUTH LOGIN.
	loginChallenge string
	greetedAs      string
	mu             sync.Mutex
	from           string
	to             []string
	data           string
	loggedIn       string
	listener       net.Listener
	sessions       int
	startTLSs      int
}

func startSMTP(t *testing.T, s *smtpServer) (host string, port int) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s.listener = l
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go s.serve(conn)
		}
	}()
	h, p, _ := net.SplitHostPort(l.Addr().String())
	port, _ = strconv.Atoi(p)
	return h, port
}

func (s *smtpServer) serve(conn net.Conn) {
	defer conn.Close()
	s.mu.Lock()
	s.sessions++
	s.mu.Unlock()
	r := bufio.NewReader(conn)
	say := func(line string) { io.WriteString(conn, line+"\r\n") }
	read := func() string { line, _ := r.ReadString('\n'); return strings.TrimRight(line, "\r\n") }
	b64 := func(s string) string { d, _ := base64.StdEncoding.DecodeString(s); return string(d) }

	say("220 test ESMTP")
	for {
		line := read()
		cmd := strings.ToUpper(line)
		switch {
		case line == "":
			return
		case s.hello != "" && (strings.HasPrefix(cmd, "EHLO") || strings.HasPrefix(cmd, "HELO")):
			say(s.hello)
			if strings.HasPrefix(s.hello, "421") {
				return
			}
		case s.authReply != "" && strings.HasPrefix(cmd, "AUTH"):
			say(strings.ReplaceAll(s.authReply, "$LINE", line))
		case strings.HasPrefix(cmd, "EHLO"):
			s.mu.Lock()
			s.greetedAs = strings.TrimSpace(line[len("EHLO"):])
			s.mu.Unlock()
			if s.auth != "" {
				say("250-test")
				say("250 AUTH " + s.auth)
			} else {
				say("250 test")
			}
		case strings.HasPrefix(cmd, "AUTH PLAIN"):
			parts := strings.Split(b64(strings.TrimSpace(line[len("AUTH PLAIN"):])), "\x00")
			if len(parts) == 3 && parts[2] == "secret" {
				s.mu.Lock()
				s.loggedIn = "plain:" + parts[1]
				s.mu.Unlock()
				say("235 ok")
			} else {
				say("535 bad credentials")
			}
		case strings.HasPrefix(cmd, "AUTH LOGIN"):
			say("334 " + base64.StdEncoding.EncodeToString([]byte("Username:")))
			user := b64(read())
			say("334 " + base64.StdEncoding.EncodeToString([]byte("Password:")))
			if s.loginChallenge != "" {
				read()
				say("334 " + base64.StdEncoding.EncodeToString([]byte(s.loginChallenge)))
				read()
				say("501 cancelled")
				continue
			}
			if b64(read()) == "secret" {
				s.mu.Lock()
				s.loggedIn = "login:" + user
				s.mu.Unlock()
				say("235 ok")
			} else {
				say("535 bad credentials")
			}
		case strings.HasPrefix(cmd, "MAIL FROM:"):
			s.mu.Lock()
			s.from = strings.Trim(strings.Fields(line[len("MAIL FROM:"):])[0], "<>")
			s.mu.Unlock()
			say("250 ok")
		case strings.HasPrefix(cmd, "RCPT TO:"):
			to := strings.Trim(strings.TrimSpace(line[len("RCPT TO:"):]), "<>")
			if to == s.rejectTo {
				say("550 no such user")
				continue
			}
			if to == s.deferTo {
				say("451 try again later")
				continue
			}
			s.mu.Lock()
			s.to = append(s.to, to)
			s.mu.Unlock()
			say("250 ok")
		case cmd == "DATA":
			if s.failData != 0 {
				say(strconv.Itoa(s.failData) + " cannot take it")
				continue
			}
			say("354 go ahead")
			var data strings.Builder
			for {
				l, err := r.ReadString('\n')
				if err != nil || l == ".\r\n" {
					break
				}
				data.WriteString(strings.TrimPrefix(l, "."))
			}
			s.mu.Lock()
			s.data = data.String()
			s.mu.Unlock()
			say("250 queued")
		case cmd == "QUIT":
			say("221 bye")
			return
		default:
			say("502 what")
		}
	}
}

func emailSink(host string, port int, mutate func(*config.Email)) *Email {
	cfg := config.Email{Host: host, Port: port, TLS: config.TLSNone,
		From: "Jeblog <jeblog@example.com>", To: []string{"ops@example.com", "Dev Team <dev@example.com>"}}
	if mutate != nil {
		mutate(&cfg)
	}
	return NewEmail(cfg)
}

func TestEmailCrash(t *testing.T) {
	srv := &smtpServer{}
	host, port := startSMTP(t, srv)
	rec := crashRecord()
	rec.Crash.Logs = "zażółć gęślą jaźń\n" + strings.Repeat("a long line ", 30) + "\n.\n..leading dots\npanic: out of memory\n"

	if err := emailSink(host, port, nil).Send(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.from != "jeblog@example.com" || strings.Join(srv.to, ",") != "ops@example.com,dev@example.com" {
		t.Errorf("envelope: from %q to %v", srv.from, srv.to)
	}

	msg, err := mail.ReadMessage(strings.NewReader(srv.data))
	if err != nil {
		t.Fatal(err)
	}
	subject, err := new(mime.WordDecoder).DecodeHeader(msg.Header.Get("Subject"))
	if err != nil || subject != "[prod] OOMKilled: shop/Deployment/checkout (app)" {
		t.Errorf("subject = %q (%v)", subject, err)
	}
	from, err := msg.Header.AddressList("From")
	if err != nil || len(from) != 1 || from[0].Name != "Jeblog" || from[0].Address != "jeblog@example.com" {
		t.Errorf("From = %q (%v)", msg.Header.Get("From"), err)
	}
	to, err := msg.Header.AddressList("To")
	if err != nil || len(to) != 2 || to[0].Address != "ops@example.com" || to[1].Name != "Dev Team" || to[1].Address != "dev@example.com" {
		t.Errorf("To = %q (%v)", msg.Header.Get("To"), err)
	}
	for _, h := range []string{"Date", "Message-Id", "References", "Mime-Version"} {
		if msg.Header.Get(h) == "" {
			t.Errorf("header %s is missing", h)
		}
	}
	body, err := io.ReadAll(quotedprintable.NewReader(msg.Body))
	if err != nil {
		t.Fatal(err)
	}
	text := strings.ReplaceAll(string(body), "\r\n", "\n")
	for _, want := range []string{
		"Container app of pod shop/checkout-7d9f8-abcde terminated: OOMKilled.",
		"Workload:   Deployment/checkout", "Exit code:  137 (signal 9)", "Restarts:   4", "Node:       node-1",
		"zażółć gęślą jaźń\n", strings.Repeat("a long line ", 30) + "\n", "\n.\n..leading dots\npanic: out of memory\n",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("body does not contain %q:\n%s", want, text)
		}
	}
	// No line of the encoded message may exceed what SMTP allows.
	for _, line := range strings.Split(srv.data, "\r\n") {
		if len(line) > 998 {
			t.Errorf("line of %d bytes in the message", len(line))
		}
	}
}

func TestEmailEvent(t *testing.T) {
	srv := &smtpServer{}
	host, port := startSMTP(t, srv)
	if err := emailSink(host, port, nil).Send(context.Background(), eventRecord()); err != nil {
		t.Fatal(err)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	msg, _ := mail.ReadMessage(strings.NewReader(srv.data))
	body, _ := io.ReadAll(quotedprintable.NewReader(msg.Body))
	for _, want := range []string{"Warning event FailedScheduling on Pod/checkout-7d9f8-abcde.", "0/3 nodes are available: <none>", "Count:      3"} {
		if !strings.Contains(string(body), want) {
			t.Errorf("body does not contain %q:\n%s", want, body)
		}
	}
}

func TestEmailThreadsRepeats(t *testing.T) {
	e := emailSink("localhost", 25, nil)
	header := func(rec interface{ GroupKey() string }, msg []byte, name string) string {
		m, err := mail.ReadMessage(strings.NewReader(string(msg)))
		if err != nil {
			t.Fatal(err)
		}
		return m.Header.Get(name)
	}
	first, again := crashRecord(), crashRecord()
	again.ID = "crash/uid/app/c2"
	a, b := e.message(first), e.message(again)
	if header(first, a, "References") != header(again, b, "References") {
		t.Error("repeats of the same crash must share a thread")
	}
	if header(first, a, "Message-Id") == header(again, b, "Message-Id") {
		t.Error("every message needs its own ID")
	}
	if header(first, a, "References") == header(first, e.message(eventRecord()), "References") {
		t.Error("different subjects must not share a thread")
	}
}

func TestEmailHeaderInjection(t *testing.T) {
	e := emailSink("localhost", 25, nil)
	rec := eventRecord()
	rec.Reason = "Bad\r\nBcc: attacker@example.com"
	m, err := mail.ReadMessage(strings.NewReader(string(e.message(rec))))
	if err != nil {
		t.Fatal(err)
	}
	if m.Header.Get("Bcc") != "" {
		t.Fatal("a record was able to add a header")
	}
}

// The addresses come from the configuration, display names and all, and
// still have to make a well-formed header.
func TestEmailAddressHeaders(t *testing.T) {
	var many []string
	for i := range 40 {
		many = append(many, fmt.Sprintf("Some Person %d <some.person.%d@example.com>", i, i))
	}
	e := emailSink("localhost", 25, func(c *config.Email) {
		c.From = "Zespół SRE <sre@example.com>"
		c.To = many
	})
	raw := string(e.message(eventRecord()))
	head, _, _ := strings.Cut(raw, "\r\n\r\n")
	for _, line := range strings.Split(head, "\r\n") {
		if len(line) > 998 {
			t.Errorf("header line of %d bytes: %.60s...", len(line), line)
		}
		for _, r := range line {
			if r > 126 || r < ' ' && r != '\t' {
				t.Errorf("header line is not printable ASCII: %q", line)
				break
			}
		}
	}
	m, err := mail.ReadMessage(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	from, err := m.Header.AddressList("From")
	if err != nil || len(from) != 1 || from[0].Name != "Zespół SRE" || from[0].Address != "sre@example.com" {
		t.Errorf("From = %q (%v)", m.Header.Get("From"), err)
	}
	to, err := m.Header.AddressList("To")
	if err != nil || len(to) != len(many) || to[39].Name != "Some Person 39" || to[39].Address != "some.person.39@example.com" {
		t.Errorf("To has %d addresses (%v): %q", len(to), err, m.Header.Get("To"))
	}

	// mail.ParseAddress accepts a comment with a line break in it.
	e = emailSink("localhost", 25, func(c *config.Email) {
		c.From = "a@b.c (x\r\nBcc: e@x.y)"
		c.To = []string{"d@e.f (y\r\nCc: g@h.i)"}
	})
	if e.from != "a@b.c" || len(e.to) != 1 || e.to[0] != "d@e.f" {
		t.Errorf("envelope: from %q to %q", e.from, e.to)
	}
	m, err = mail.ReadMessage(bytes.NewReader(e.message(eventRecord())))
	if err != nil {
		t.Fatal(err)
	}
	if m.Header.Get("Bcc") != "" || m.Header.Get("Cc") != "" {
		t.Fatalf("an address was able to add a header: %v", m.Header)
	}
}

func TestEmailAuth(t *testing.T) {
	for _, tc := range []struct{ offered, want string }{
		{"PLAIN LOGIN", "plain:jeblog"},
		{"LOGIN XOAUTH2", "login:jeblog"},
	} {
		t.Run(tc.offered, func(t *testing.T) {
			srv := &smtpServer{auth: tc.offered}
			host, port := startSMTP(t, srv)
			s := emailSink(host, port, func(c *config.Email) { c.Username, c.Password = "jeblog", "secret" })
			if err := s.Send(context.Background(), eventRecord()); err != nil {
				t.Fatal(err)
			}
			srv.mu.Lock()
			defer srv.mu.Unlock()
			if srv.loggedIn != tc.want {
				t.Errorf("logged in as %q, want %q", srv.loggedIn, tc.want)
			}
		})
	}
}

func TestEmailErrors(t *testing.T) {
	var permanent *PermanentError
	send := func(t *testing.T, srv *smtpServer, mutate func(*config.Email)) error {
		t.Helper()
		host, port := startSMTP(t, srv)
		return emailSink(host, port, mutate).Send(context.Background(), eventRecord())
	}

	t.Run("wrong password is permanent", func(t *testing.T) {
		err := send(t, &smtpServer{auth: "PLAIN"}, func(c *config.Email) { c.Username, c.Password = "jeblog", "wrong" })
		if !errors.As(err, &permanent) {
			t.Fatalf("err = %v, want a PermanentError", err)
		}
		if strings.Contains(err.Error(), "wrong") {
			t.Fatalf("the password leaked into the error: %v", err)
		}
	})
	t.Run("no usable mechanism is permanent", func(t *testing.T) {
		err := send(t, &smtpServer{auth: "XOAUTH2"}, func(c *config.Email) { c.Username, c.Password = "jeblog", "secret" })
		if !errors.As(err, &permanent) || !strings.Contains(err.Error(), "XOAUTH2") {
			t.Fatalf("err = %v, want a PermanentError naming what is offered", err)
		}
	})
	t.Run("a refused recipient does not cost the others their mail", func(t *testing.T) {
		srv := &smtpServer{rejectTo: "dev@example.com"}
		host, port := startSMTP(t, srv)
		var log bytes.Buffer
		s := emailSink(host, port, nil)
		s.log = slog.New(slog.NewTextHandler(&log, nil))
		if err := s.Send(context.Background(), eventRecord()); err != nil {
			t.Fatalf("err = %v, want the message sent to the recipient that was accepted", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if strings.Join(srv.to, ",") != "ops@example.com" || !strings.Contains(srv.data, "FailedScheduling") {
			t.Errorf("accepted recipients %v got %d bytes", srv.to, len(srv.data))
		}
		if !strings.Contains(log.String(), "level=WARN") || !strings.Contains(log.String(), "dev@example.com") {
			t.Errorf("the refused recipient is not in the log: %q", log.String())
		}
	})
	t.Run("every recipient refused is permanent", func(t *testing.T) {
		srv := &smtpServer{rejectTo: "dev@example.com"}
		err := send(t, srv, func(c *config.Email) { c.To = []string{"dev@example.com"} })
		if !errors.As(err, &permanent) || !strings.Contains(err.Error(), "dev@example.com") {
			t.Fatalf("err = %v, want a PermanentError naming the recipient", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.data != "" {
			t.Fatal("a message was sent to nobody")
		}
	})
	t.Run("a recipient put off fails the attempt for all", func(t *testing.T) {
		// Sending to the others now would give them the mail again on the retry.
		srv := &smtpServer{deferTo: "dev@example.com"}
		err := send(t, srv, nil)
		if err == nil || errors.As(err, &permanent) || !strings.Contains(err.Error(), "dev@example.com") {
			t.Fatalf("err = %v, want a retryable error naming the recipient", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.data != "" {
			t.Fatal("the message was sent although the attempt failed")
		}
	})
	t.Run("temporary failure is retryable", func(t *testing.T) {
		err := send(t, &smtpServer{failData: 451}, nil)
		if err == nil || errors.As(err, &permanent) {
			t.Fatalf("err = %v, want a retryable error", err)
		}
	})
	t.Run("missing STARTTLS is refused, not ignored", func(t *testing.T) {
		srv := &smtpServer{}
		err := send(t, srv, func(c *config.Email) { c.TLS = config.TLSStartTLS })
		if !errors.As(err, &permanent) || !strings.Contains(err.Error(), "STARTTLS") {
			t.Fatalf("err = %v, want a PermanentError about STARTTLS", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.data != "" {
			t.Fatal("the message was sent in the clear")
		}
	})
	// The test server is on this machine, the one place a password may go in
	// the clear. session is handed the connection, so the sink can believe it
	// is talking to another host.
	remote := func(t *testing.T, srv *smtpServer, mutate func(*config.Email)) error {
		t.Helper()
		host, port := startSMTP(t, srv)
		conn, err := net.Dial("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		s := emailSink("relay.example.com", port, mutate)
		msg := s.message(eventRecord())
		if err := s.session(conn, nil, func(c *smtp.Client) error { return s.deliver(c, msg) }); err != nil {
			return classifySMTP(err)
		}
		return nil
	}
	for _, offered := range []string{"PLAIN LOGIN", "LOGIN"} {
		t.Run("a password is not sent in the clear, offered "+offered, func(t *testing.T) {
			srv := &smtpServer{auth: offered}
			err := remote(t, srv, func(c *config.Email) { c.Username, c.Password = "jeblog", "secret" })
			if !errors.As(err, &permanent) || !strings.Contains(err.Error(), "unencrypted") || !strings.Contains(err.Error(), "tls: starttls") {
				t.Fatalf("err = %v, want a PermanentError that says what to change", err)
			}
			srv.mu.Lock()
			defer srv.mu.Unlock()
			if srv.loggedIn != "" || srv.data != "" {
				t.Fatalf("logged in as %q and sent %d bytes", srv.loggedIn, len(srv.data))
			}
		})
	}
	t.Run("missing STARTTLS with a password does not suggest sending it in the clear", func(t *testing.T) {
		err := remote(t, &smtpServer{auth: "PLAIN"}, func(c *config.Email) {
			c.TLS, c.Username, c.Password = config.TLSStartTLS, "jeblog", "secret"
		})
		if !errors.As(err, &permanent) || !strings.Contains(err.Error(), "STARTTLS") || !strings.Contains(err.Error(), "remove email.username") {
			t.Fatalf("err = %v, want a PermanentError about STARTTLS and the password", err)
		}
	})
	t.Run("unreachable server is retryable", func(t *testing.T) {
		l, _ := net.Listen("tcp", "127.0.0.1:0")
		_, p, _ := net.SplitHostPort(l.Addr().String())
		l.Close()
		port, _ := strconv.Atoi(p)
		err := emailSink("127.0.0.1", port, nil).Send(context.Background(), eventRecord())
		if err == nil || errors.As(err, &permanent) {
			t.Fatalf("err = %v, want a retryable error", err)
		}
	})
	t.Run("a silent server does not hang the sink", func(t *testing.T) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		go func() {
			if c, err := l.Accept(); err == nil {
				defer c.Close()
				time.Sleep(5 * time.Second)
			}
		}()
		_, p, _ := net.SplitHostPort(l.Addr().String())
		port, _ := strconv.Atoi(p)
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		started := time.Now()
		if err := emailSink("127.0.0.1", port, nil).Send(ctx, eventRecord()); err == nil {
			t.Fatal("expected an error")
		}
		if time.Since(started) > 2*time.Second {
			t.Fatalf("Send took %v after its context expired", time.Since(started))
		}
	})
}

func TestEmailDefaults(t *testing.T) {
	if e := NewEmail(config.Email{Host: "h", From: "a@b.c", To: []string{"d@e.f"}}); e.cfg.Port != 587 || e.cfg.TLS != config.TLSStartTLS {
		t.Errorf("defaults: %+v", e.cfg)
	}
	if e := NewEmail(config.Email{Host: "h", TLS: config.TLSImplicit, From: "a@b.c", To: []string{"d@e.f"}}); e.cfg.Port != 465 {
		t.Errorf("implicit TLS should default to port 465, got %d", e.cfg.Port)
	}
}

func TestEmailLifecycle(t *testing.T) {
	srv := &smtpServer{}
	host, port := startSMTP(t, srv)
	if err := emailSink(host, port, nil).Send(context.Background(), startedRecord()); err != nil {
		t.Fatal(err)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	msg, _ := mail.ReadMessage(strings.NewReader(srv.data))
	if subject := msg.Header.Get("Subject"); subject != "[prod] jeblog started" {
		t.Errorf("subject = %q", subject)
	}
	body, _ := io.ReadAll(quotedprintable.NewReader(msg.Body))
	for _, want := range []string{"No replica had been running for 4m12s <sic>.", "Namespace:  monitoring",
		"Replica:    jeblog-5d8f7c-x2x4q_1f2e", "Version:    1.2.3", "Down since: 2026-06-01T11:55:48Z"} {
		if !strings.Contains(string(body), want) {
			t.Errorf("body does not contain %q:\n%s", want, body)
		}
	}
}

func TestEmailShowsTheHint(t *testing.T) {
	srv := &smtpServer{}
	host, port := startSMTP(t, srv)
	if err := emailSink(host, port, nil).Send(context.Background(), hintedRecord()); err != nil {
		t.Fatal(err)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	msg, _ := mail.ReadMessage(strings.NewReader(srv.data))
	body, _ := io.ReadAll(quotedprintable.NewReader(msg.Body))
	if want := "Hint: A node is <on> its way. To drop records like this one, add an entry with hints: [pod-waiting-for-node] to ignore."; !strings.Contains(string(body), want) {
		t.Errorf("body does not contain %q:\n%s", want, body)
	}
}

func TestEmailCheck(t *testing.T) {
	login := func(password string) func(*config.Email) {
		return func(c *config.Email) { c.Username, c.Password = "jeblog", password }
	}
	t.Run("logs in and sends nothing", func(t *testing.T) {
		srv := &smtpServer{auth: "PLAIN"}
		host, port := startSMTP(t, srv)
		if err := emailSink(host, port, login("secret")).Check(context.Background()); err != nil {
			t.Fatal(err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.loggedIn != "plain:jeblog" || srv.from != "" || len(srv.to) != 0 || srv.data != "" {
			t.Fatalf("logged in as %q, from %q, to %q, data %q", srv.loggedIn, srv.from, srv.to, srv.data)
		}
	})
	for _, offered := range []string{"PLAIN", "LOGIN"} {
		t.Run("a password the server does not take, by "+offered, func(t *testing.T) {
			srv := &smtpServer{auth: offered}
			host, port := startSMTP(t, srv)
			err := emailSink(host, port, login("WRONG")).Check(context.Background())
			if refusal(err) != "refused" || !strings.Contains(err.Error(), "authentication") || strings.Contains(err.Error(), "WRONG") {
				t.Fatalf("err = %v, want a refusal that does not quote the password", err)
			}
		})
	}
	t.Run("a server that offers no way to log in", func(t *testing.T) {
		host, port := startSMTP(t, &smtpServer{})
		if err := emailSink(host, port, login("secret")).Check(context.Background()); refusal(err) != "refused" {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("a server without STARTTLS where it is asked for", func(t *testing.T) {
		host, port := startSMTP(t, &smtpServer{})
		err := emailSink(host, port, func(c *config.Email) { c.TLS = config.TLSStartTLS }).Check(context.Background())
		if refusal(err) != "refused" || !strings.Contains(err.Error(), "STARTTLS") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("without a login the server is only greeted", func(t *testing.T) {
		srv := &smtpServer{}
		host, port := startSMTP(t, srv)
		if err := emailSink(host, port, nil).Check(context.Background()); err != nil {
			t.Fatal(err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.sessions != 1 || srv.from != "" || srv.data != "" {
			t.Fatalf("%d sessions, from %q, data %q", srv.sessions, srv.from, srv.data)
		}
	})
	t.Run("nobody there", func(t *testing.T) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		host, p, _ := net.SplitHostPort(l.Addr().String())
		port, _ := strconv.Atoi(p)
		l.Close()
		if err := emailSink(host, port, login("secret")).Check(context.Background()); refusal(err) != "unknown" {
			t.Fatalf("err = %v", err)
		}
	})
	for _, tc := range []struct {
		name, hello string
		mode        string
		login       bool
		want        string
	}{
		{"a server that cannot greet just now, with STARTTLS", "451 4.3.2 try later", config.TLSStartTLS, false, "unknown"},
		{"a server that closes, with STARTTLS", "421 4.3.2 closing", config.TLSStartTLS, false, "unknown"},
		{"a server that cannot greet just now, with a login", "451 4.3.2 try later", config.TLSNone, true, "unknown"},
		{"a server that will not serve this client, without a login", "550 5.7.1 not you", config.TLSNone, false, "refused"},
		{"a server that will not serve this client, with STARTTLS", "550 5.7.1 not you", config.TLSStartTLS, false, "refused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host, port := startSMTP(t, &smtpServer{hello: tc.hello, auth: "PLAIN"})
			s := emailSink(host, port, func(c *config.Email) {
				c.TLS = tc.mode
				if tc.login {
					c.Username, c.Password = "jeblog", "secret"
				}
			})
			if err := s.Check(context.Background()); refusal(err) != tc.want {
				t.Fatalf("err = %v, want %s", err, tc.want)
			}
		})
	}
	// A server may quote the command it refuses, whole, cut short or
	// changed, and the command carries the credentials.
	plain := base64.StdEncoding.EncodeToString([]byte("\x00jeblog\x00hunter2-password"))
	for _, tc := range []struct{ name, offered, reply, want string }{
		{"quoted whole", "PLAIN", `500 5.5.1 Command unrecognized: "$LINE"`, "refused"},
		{"quoted in part", "PLAIN", "500 5.5.1 unrecognized: " + plain[:20] + "...", "refused"},
		{"quoted without a code", "PLAIN", "Unknown command: $LINE", "unknown"},
		{"quoted after a code that is none", "PLAIN", "5x0 $LINE", "unknown"},
		{"the password in a challenge", "LOGIN", "bad hunter2-password", "unknown"},
	} {
		t.Run("a refused login "+tc.name+" says nothing of the password", func(t *testing.T) {
			srv := &smtpServer{auth: tc.offered, authReply: tc.reply}
			if tc.offered == "LOGIN" {
				srv.authReply = ""
				srv.loginChallenge = tc.reply
			}
			host, port := startSMTP(t, srv)
			err := emailSink(host, port, login("hunter2-password")).Check(context.Background())
			if refusal(err) != tc.want || strings.Contains(err.Error(), plain[:8]) || strings.Contains(err.Error(), "hunter2") {
				t.Fatalf("err = %v, want %s", err, tc.want)
			}
		})
	}
	t.Run("a refused login keeps its codes", func(t *testing.T) {
		host, port := startSMTP(t, &smtpServer{auth: "PLAIN"})
		err := emailSink(host, port, login("WRONG")).Check(context.Background())
		if refusal(err) != "refused" || !strings.Contains(err.Error(), "535") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("the server is greeted as localhost, as net/smtp does", func(t *testing.T) {
		srv := &smtpServer{}
		host, port := startSMTP(t, srv)
		if err := emailSink(host, port, nil).Check(context.Background()); err != nil {
			t.Fatal(err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.greetedAs != "localhost" {
			t.Fatalf("greeted as %q", srv.greetedAs)
		}
	})
}
