// Package notify tells a person when the engine finds a root cause (M9, docs/decisions/0013).
//
// Two parts: this file writes and sends one email; notify.go decides which incidents are due
// one and remembers which were sent.
package notify

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"html/template"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"net/smtp"
	"net/textproto"
	"net/url"
	"strings"
	"time"

	"taproot/internal/incident"
)

// Kinds of message.
const (
	Opened   = "opened"
	Resolved = "resolved"
)

// Email is where and how to send. User and Password are optional: a local test server needs none.
type Email struct {
	Addr           string // host:port of the SMTP server
	User, Password string
	From           string
	To             []string
	GrafanaURL     string // e.g. http://localhost:3001, for the evidence link
}

// Validate reports a setting that could never work, so it shows at start-up, not at the first incident.
func (e Email) Validate() error {
	if _, _, err := net.SplitHostPort(e.Addr); err != nil {
		return fmt.Errorf("SMTP address %q: want host:port", e.Addr)
	}
	if len(e.To) == 0 {
		return errors.New("no one to send alerts to")
	}
	for _, a := range append([]string{e.From}, e.To...) {
		if _, err := mail.ParseAddress(a); err != nil {
			return fmt.Errorf("email address %q: %w", a, err)
		}
	}
	return nil
}

// Send writes the message for one incident and hands it to the SMTP server. It returns nil only
// once the server has accepted it.
func (e Email) Send(ctx context.Context, in incident.Incident, kind string) error {
	msg, err := e.message(in, kind, time.Now())
	if err != nil {
		return err
	}
	host, _, err := net.SplitHostPort(e.Addr)
	if err != nil {
		return err
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", e.Addr)
	if err != nil {
		return fmt.Errorf("mail server: %w", err)
	}
	defer conn.Close()
	if d, ok := ctx.Deadline(); ok {
		conn.SetDeadline(d) // net/smtp has no timeouts of its own
	}
	c, err := smtp.NewClient(conn, host)
	if err != nil {
		return fmt.Errorf("mail server: %w", err)
	}
	defer c.Close()
	if ok, _ := c.Extension("STARTTLS"); ok {
		if err := c.StartTLS(&tls.Config{ServerName: host}); err != nil {
			return fmt.Errorf("mail server TLS: %w", err)
		}
	}
	if e.User != "" {
		// PlainAuth refuses to send the password without TLS (localhost excepted).
		if err := c.Auth(smtp.PlainAuth("", e.User, e.Password, host)); err != nil {
			return fmt.Errorf("mail server login: %w", err)
		}
	}
	if err := c.Mail(bare(e.From)); err != nil {
		return fmt.Errorf("mail from: %w", err)
	}
	for _, to := range e.To {
		if err := c.Rcpt(bare(to)); err != nil {
			return fmt.Errorf("mail to: %w", err)
		}
	}
	w, err := c.Data()
	if err != nil {
		return fmt.Errorf("mail data: %w", err)
	}
	if _, err := w.Write(msg); err != nil {
		return fmt.Errorf("mail data: %w", err)
	}
	if err := w.Close(); err != nil { // the server says yes or no here
		return fmt.Errorf("mail data: %w", err)
	}
	c.Quit() // accepted already; a failed goodbye doesn't matter
	return nil
}

func bare(addr string) string {
	if a, err := mail.ParseAddress(addr); err == nil {
		return a.Address
	}
	return addr
}

// link opens the Incident dashboard on this incident, from 10 minutes before it to 5 after.
func (e Email) link(in incident.Incident) string {
	to := "now"
	if in.EndedAt != nil {
		to = fmt.Sprint(in.EndedAt.Add(5 * time.Minute).UnixMilli())
	}
	q := url.Values{"var-incident": {fmt.Sprint(in.ID)}, "from": {fmt.Sprint(in.StartedAt.Add(-10 * time.Minute).UnixMilli())}, "to": {to}}
	return strings.TrimRight(e.GrafanaURL, "/") + "/d/taproot-incident?" + q.Encode()
}

// view is what the templates show.
type view struct {
	Resolved                bool
	Headline, Meta, Summary string
	Reasons                 []string
	Findings, Effects, Logs []string
	Link                    string
}

const clock = "15:04:05"

func (e Email) view(in incident.Incident, kind string) view {
	v := view{Resolved: kind == Resolved, Link: e.link(in)}
	if v.Resolved {
		ended := in.LastSeen
		if in.EndedAt != nil {
			ended = *in.EndedAt
		}
		v.Headline = fmt.Sprintf("%s has recovered", in.Cause)
		v.Meta = fmt.Sprintf("Incident #%d ran from %s to %s UTC (%s).", in.ID, in.StartedAt.UTC().Format("2006-01-02 "+clock),
			ended.UTC().Format(clock), ended.Sub(in.StartedAt).Round(time.Second))
		return v
	}
	v.Headline = fmt.Sprintf("%s is the likely root cause", in.Cause)
	v.Meta = fmt.Sprintf("Incident #%d, abnormal since %s UTC, %s confidence.", in.ID, in.StartedAt.UTC().Format("2006-01-02 "+clock), in.Confidence)
	switch n := len(in.Explains); n {
	case 0:
		v.Summary = "No other service is affected so far."
	default:
		names := make([]string, n)
		for i, x := range in.Explains {
			names[i] = x.Component
		}
		v.Summary = "It explains the trouble in " + strings.Join(names, ", ") + "."
	}
	v.Reasons = in.Reasons
	for _, f := range in.Findings {
		sig := f.Signal
		if f.Detail != "" {
			sig += " (" + f.Detail + ")"
		}
		word := "peaked at"
		if f.Kind == "trend" {
			word = "climbing, now"
		}
		v.Findings = append(v.Findings, fmt.Sprintf("%s %s %.1f; normal is %.1f ± %.1f (since %s)", sig, word, f.Peak, f.Mean, f.StdDev, f.Since.UTC().Format(clock)))
	}
	for _, x := range in.Explains {
		v.Effects = append(v.Effects, fmt.Sprintf("%s, abnormal since %s: %s", x.Component, x.Since.UTC().Format(clock), strings.Join(x.Path, " → ")))
	}
	for i, l := range in.Logs {
		if i == 5 {
			break // the dashboard has the rest
		}
		body := strings.Join(strings.Fields(l.Body), " ")
		if r := []rune(body); len(r) > 200 {
			body = string(r[:200]) + "…"
		}
		v.Logs = append(v.Logs, fmt.Sprintf("%s %s ×%d: %s", l.Service, l.Severity, l.Count, body))
	}
	return v
}

func subject(in incident.Incident, kind string) string {
	if kind == Resolved {
		return fmt.Sprintf("[Taproot] Resolved: %s (incident #%d)", in.Cause, in.ID)
	}
	return fmt.Sprintf("[Taproot] Root cause: %s (%s confidence, incident #%d)", in.Cause, in.Confidence, in.ID)
}

func (v view) text() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n\n%s\n", v.Headline, v.Meta)
	if v.Summary != "" {
		fmt.Fprintf(&b, "%s\n", v.Summary)
	}
	for _, s := range v.sections() {
		if len(s.Lines) == 0 {
			continue
		}
		fmt.Fprintf(&b, "\n%s\n", s.Title)
		for _, l := range s.Lines {
			fmt.Fprintf(&b, "  - %s\n", l)
		}
	}
	fmt.Fprintf(&b, "\nEvidence: %s\n", v.Link)
	return b.String()
}

type section struct {
	Title string
	Lines []string
}

func (v view) sections() []section {
	return []section{{"What went abnormal", v.Findings}, {"What it affects", v.Effects}, {"Why this one", v.Reasons}, {"Matching logs", v.Logs}}
}

// Sections is for the HTML template.
func (v view) Sections() []section { return v.sections() }

// html/template escapes everything: component names and log lines come from the watched system.
var page = template.Must(template.New("mail").Parse(`<!doctype html>
<html><body style="margin:0;padding:24px;font:15px/1.5 -apple-system,Segoe UI,Helvetica,Arial,sans-serif;color:#1c1f23">
<h1 style="margin:0 0 8px;font-size:20px;color:{{if .Resolved}}#1a7f4b{{else}}#b3261e{{end}}">{{.Headline}}</h1>
<p style="margin:0 0 4px">{{.Meta}}</p>
{{if .Summary}}<p style="margin:0 0 4px">{{.Summary}}</p>{{end}}
<p style="margin:16px 0"><a href="{{.Link}}" style="color:#0b57d0;font-weight:600">Open the evidence in Grafana</a></p>
{{range .Sections}}{{if .Lines}}<h2 style="margin:16px 0 4px;font-size:15px">{{.Title}}</h2>
<ul style="margin:0;padding-left:20px">{{range .Lines}}<li>{{.}}</li>{{end}}</ul>
{{end}}{{end}}</body></html>
`))

// message builds the whole email: headers, then the same content as text and as HTML.
func (e Email) message(in incident.Incident, kind string, now time.Time) ([]byte, error) {
	v := e.view(in, kind)
	var htmlBody bytes.Buffer
	if err := page.Execute(&htmlBody, v); err != nil {
		return nil, fmt.Errorf("render email: %w", err)
	}
	var body bytes.Buffer
	mp := multipart.NewWriter(&body)
	for _, p := range []struct{ typ, content string }{{"text/plain", v.text()}, {"text/html", htmlBody.String()}} {
		w, err := mp.CreatePart(textproto.MIMEHeader{"Content-Type": {p.typ + "; charset=utf-8"}, "Content-Transfer-Encoding": {"quoted-printable"}})
		if err != nil {
			return nil, err
		}
		q := quotedprintable.NewWriter(w)
		q.Write([]byte(p.content))
		if err := q.Close(); err != nil {
			return nil, err
		}
	}
	if err := mp.Close(); err != nil {
		return nil, err
	}
	// The same incident and kind always get the same Message-ID. If the engine dies between
	// sending and noting it, the repeat is recognisable. Resolved replies to opened, so mail
	// programs keep the two together.
	id := func(k string) string {
		return fmt.Sprintf("<incident-%d-%d-%s@taproot>", in.ID, in.StartedAt.Unix(), k)
	}
	var out bytes.Buffer
	head := func(k, v string) { fmt.Fprintf(&out, "%s: %s\r\n", k, v) }
	head("From", header(e.From))
	head("To", header(strings.Join(e.To, ", ")))
	head("Subject", mime.QEncoding.Encode("utf-8", header(subject(in, kind))))
	head("Date", now.Format(time.RFC1123Z))
	head("Message-ID", id(kind))
	if kind == Resolved {
		head("In-Reply-To", id(Opened))
		head("References", id(Opened))
	}
	head("MIME-Version", "1.0")
	head("Content-Type", `multipart/alternative; boundary="`+mp.Boundary()+`"`)
	out.WriteString("\r\n")
	out.Write(body.Bytes())
	return out.Bytes(), nil
}

// header keeps a value on one line, so nothing in it can start a header of its own.
func header(s string) string { return strings.NewReplacer("\r", " ", "\n", " ").Replace(s) }
