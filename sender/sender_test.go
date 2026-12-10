package sender

import (
	"bufio"
	"net"
	"net/smtp"
	"strings"
	"testing"

	"scalemail/emailq"
)

// fakeMX is a minimal SMTP server that holds transaction state the way Microsoft 365 does: a
// second MAIL FROM without RSET is refused with 503.
type fakeMX struct {
	rejectRcpt   string // RCPT TO answered 550
	dropOnRcpt   string // RCPT TO that makes the server hang up
	rejectBodyOf string // sender whose message is refused after the body
}

func (f fakeMX) serve(conn net.Conn) {
	defer conn.Close()

	r := bufio.NewReader(conn)
	reply := func(s string) { conn.Write([]byte(s + "\r\n")) }

	reply("220 fake ESMTP")

	inTxn := false
	from := ""

	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}

		cmd := strings.TrimSpace(line)
		upper := strings.ToUpper(cmd)

		switch {
		case strings.HasPrefix(upper, "EHLO"), strings.HasPrefix(upper, "HELO"):
			reply("250 fake")
		case strings.HasPrefix(upper, "MAIL FROM:"):
			if inTxn {
				reply("503 5.5.2 Sender already specified")
				continue
			}
			inTxn = true
			from = cmd
			reply("250 2.1.0 Sender OK")
		case strings.HasPrefix(upper, "RCPT TO:"):
			if f.dropOnRcpt != "" && strings.Contains(cmd, f.dropOnRcpt) {
				return
			}
			if f.rejectRcpt != "" && strings.Contains(cmd, f.rejectRcpt) {
				reply("550 5.1.1 Recipient address rejected")
				continue
			}
			reply("250 2.1.5 Recipient OK")
		case upper == "DATA":
			reply("354 Start mail input")
			for {
				l, err := r.ReadString('\n')
				if err != nil {
					return
				}
				if l == ".\r\n" {
					break
				}
			}
			inTxn = false
			if f.rejectBodyOf != "" && strings.Contains(from, f.rejectBodyOf) {
				reply("554 5.7.1 Message rejected")
				continue
			}
			reply("250 2.6.0 Queued")
		case upper == "RSET":
			inTxn = false
			reply("250 2.0.0 Reset")
		case upper == "QUIT":
			reply("221 2.0.0 Bye")
			return
		default:
			reply("500 5.5.1 Unknown command")
		}
	}
}

func dialFake(t *testing.T, f fakeMX) *Connection {
	t.Helper()

	client, server := net.Pipe()
	go f.serve(server)

	c, err := smtp.NewClient(client, "fake")
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	conn := NewConnection("test.local")
	conn.c = c

	if err := conn.Hello(); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	t.Cleanup(conn.Close)

	return conn
}

func msg(from string, to ...string) *emailq.Msg {
	return &emailq.Msg{
		From: from,
		To:   to,
		Data: []byte("Subject: test\r\n\r\nbody\r\n"),
	}
}

// The bug behind devops-infrastructure#650: one rejected recipient made every later message in
// the batch fail with 503, on every retry.
func TestRejectedRecipientDoesNotPoisonTheSession(t *testing.T) {
	c := dialFake(t, fakeMX{rejectRcpt: "gone@example.org"})

	if err := c.Send(msg("no-reply@unifii.test", "gone@example.org")); err == nil {
		t.Fatal("expected the rejected recipient to fail")
	}

	if !c.Usable() {
		t.Fatal("session should stay usable after a rejected recipient")
	}

	if err := c.Send(msg("no-reply@unifii.test", "ok@example.org")); err != nil {
		t.Fatalf("next message on the same session failed: %v", err)
	}
}

func TestRejectedBodyLeavesTheSessionUsable(t *testing.T) {
	c := dialFake(t, fakeMX{rejectBodyOf: "spammy@unifii.test"})

	if err := c.Send(msg("spammy@unifii.test", "ok@example.org")); err == nil {
		t.Fatal("expected the body to be rejected")
	}

	if !c.Usable() {
		t.Fatal("session should stay usable after the server refuses a body")
	}

	if err := c.Send(msg("no-reply@unifii.test", "ok@example.org")); err != nil {
		t.Fatalf("next message on the same session failed: %v", err)
	}
}

func TestDroppedConnectionMarksTheSessionUnusable(t *testing.T) {
	c := dialFake(t, fakeMX{dropOnRcpt: "hangup@example.org"})

	if err := c.Send(msg("no-reply@unifii.test", "hangup@example.org")); err == nil {
		t.Fatal("expected the dropped connection to fail the send")
	}

	if c.Usable() {
		t.Fatal("session should be unusable after the server hangs up")
	}
}
