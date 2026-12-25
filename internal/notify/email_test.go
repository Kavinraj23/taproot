package notify

import (
	"bufio"
	"context"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/mail"
	"strings"
	"testing"
	"time"

	"taproot/internal/detect"
	"taproot/internal/incident"
	"taproot/internal/model"
	"taproot/internal/rootcause"
)

var t0 = time.Date(2026, 12, 25, 8, 0, 0, 0, time.UTC)

func kafkaIncident() incident.Incident {
	return incident.Incident{ID: 7, Cause: "kafka", StartedAt: t0, LastSeen: t0.Add(4 * time.Minute), Confidence: "high",
		Reasons:  []string{"1 sick component depends on kafka, and kafka turned sick first"},
		Explains: []rootcause.Effect{{Component: "fraud-detection", Since: t0.Add(time.Minute), Path: []string{"fraud-detection", "kafka"}}},
		Findings: []detect.Finding{{Component: "kafka", Signal: "consumer_lag", Detail: "fraud-detection", Kind: "level", Since: t0, Peak: 912.4, Mean: 0.2, StdDev: 1.1}},
		Logs:     []model.LogEvidence{{Service: "checkout", Severity: "error", Body: "<script>alert(1)</script> failed", Count: 3}}}
}

func testEmail() Email {
	return Email{From: "Taproot <taproot@example.test>", To: []string{"oncall@example.test"}, GrafanaURL: "http://localhost:3001/"}
}

// parts decodes a message into headers and its text and HTML bodies.
func parts(t *testing.T, raw []byte) (mail.Header, string, string) {
	t.Helper()
	m, err := mail.ReadMessage(strings.NewReader(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	_, p, err := mime.ParseMediaType(m.Header.Get("Content-Type"))
	if err != nil {
		t.Fatal(err)
	}
	mr := multipart.NewReader(m.Body, p["boundary"])
	var out []string
	for {
		part, err := mr.NextPart() // undoes quoted-printable
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(part)
		out = append(out, string(b))
	}
	if len(out) != 2 {
		t.Fatalf("%d parts, want text and HTML", len(out))
	}
	return m.Header, out[0], out[1]
}

// N1: the opened message names the cause, its evidence and what it affects, and links to it.
func TestOpenedMessage(t *testing.T) {
	raw, err := testEmail().message(kafkaIncident(), Opened, t0)
	if err != nil {
		t.Fatal(err)
	}
	h, text, html := parts(t, raw)
	if got := h.Get("Subject"); got != "[Taproot] Root cause: kafka (high confidence, incident #7)" {
		t.Errorf("subject %q", got)
	}
	for _, want := range []string{"kafka is the likely root cause", "consumer_lag (fraud-detection) peaked at 912.4; normal is 0.2 ± 1.1",
		"It explains the trouble in fraud-detection.", "fraud-detection → kafka", "kafka turned sick first", "checkout error ×3",
		"http://localhost:3001/d/taproot-incident?from=1798185000000&to=now&var-incident=7"} {
		if !strings.Contains(text, want) {
			t.Errorf("text is missing %q:\n%s", want, text)
		}
	}
	// N2: text from the watched system can't become markup.
	if strings.Contains(html, "<script>") || !strings.Contains(html, "&lt;script&gt;") {
		t.Errorf("log line not escaped in HTML:\n%s", html)
	}
}

// N3: the resolved message says how long it lasted and replies to the opened one.
func TestResolvedMessage(t *testing.T) {
	in := kafkaIncident()
	ended := t0.Add(6 * time.Minute)
	in.EndedAt = &ended
	open, _ := testEmail().message(in, Opened, t0)
	res, err := testEmail().message(in, Resolved, t0)
	if err != nil {
		t.Fatal(err)
	}
	ho, _, _ := parts(t, open)
	hr, text, _ := parts(t, res)
	if !strings.Contains(text, "kafka has recovered") || !strings.Contains(text, "(6m0s)") {
		t.Errorf("text:\n%s", text)
	}
	if hr.Get("In-Reply-To") != ho.Get("Message-Id") || hr.Get("Message-Id") == ho.Get("Message-Id") {
		t.Errorf("resolved %q replies to %q; opened is %q", hr.Get("Message-Id"), hr.Get("In-Reply-To"), ho.Get("Message-Id"))
	}
}

// N4: a component name can't add a header.
func TestNoHeaderInjection(t *testing.T) {
	in := kafkaIncident()
	in.Cause = "kafka\r\nBcc: evil@example.test"
	raw, err := testEmail().message(in, Opened, t0)
	if err != nil {
		t.Fatal(err)
	}
	if h, _, _ := parts(t, raw); h.Get("Bcc") != "" {
		t.Error("a newline in the cause became a Bcc header")
	}
}

func TestValidate(t *testing.T) {
	good := testEmail()
	good.Addr = "localhost:1025"
	if err := good.Validate(); err != nil {
		t.Errorf("good settings: %v", err)
	}
	for name, change := range map[string]func(*Email){
		"no port": func(e *Email) { e.Addr = "localhost" },
		"no one":  func(e *Email) { e.To = nil },
		"bad to":  func(e *Email) { e.To = []string{"nope"} },
		"no from": func(e *Email) { e.From = "" },
	} {
		e := good
		change(&e)
		if e.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// smtpServer is a tiny mail server: it takes one message, or refuses it if refuse is set.
func smtpServer(t *testing.T, refuse bool) (addr string, got <-chan string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	ch := make(chan string, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		r := bufio.NewReader(c)
		say := func(s string) { io.WriteString(c, s+"\r\n") }
		say("220 test")
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			switch cmd := strings.ToUpper(strings.Fields(line + " x")[0]); cmd {
			case "DATA":
				say("354 go on")
				var b strings.Builder
				for {
					l, err := r.ReadString('\n')
					if err != nil || l == ".\r\n" {
						break
					}
					b.WriteString(l)
				}
				if refuse {
					say("554 no")
					continue
				}
				ch <- b.String()
				say("250 ok")
			case "QUIT":
				say("221 bye")
				return
			default:
				say("250 ok")
			}
		}
	}()
	return l.Addr().String(), ch
}

func TestSend(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	e := testEmail()
	addr, got := smtpServer(t, false)
	e.Addr = addr
	if err := e.Send(ctx, kafkaIncident(), Opened); err != nil {
		t.Fatal(err)
	}
	if _, text, _ := parts(t, []byte(<-got)); !strings.Contains(text, "kafka") {
		t.Errorf("server got %q", text)
	}
	e.Addr, _ = smtpServer(t, true)
	if err := e.Send(ctx, kafkaIncident(), Opened); err == nil {
		t.Error("the server refused the message, but Send returned nil")
	}
}

// A mail server that accepts the connection and then says nothing can't hang the sender.
func TestSendTimesOut(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	e := testEmail()
	e.Addr = l.Addr().String()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := e.Send(ctx, kafkaIncident(), Opened); err == nil || time.Since(start) > 3*time.Second {
		t.Errorf("err %v after %v; want a timeout", err, time.Since(start))
	}
}
